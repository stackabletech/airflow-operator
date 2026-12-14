//! Shared pod-building helpers used by more than one resource builder (the rolegroup StatefulSet
//! and the Kubernetes-executor pod template): authentication volumes, git-sync resources and the
//! Vector log-collection sidecar.

use std::{collections::BTreeSet, str::FromStr};

use indoc::formatdoc;
use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::pod::{PodBuilder, container::ContainerBuilder},
    commons::product_image_selection::ResolvedProductImage,
    constant,
    crd::{authentication::ldap, git_sync},
    k8s_openapi::api::core::v1::Container as K8sContainer,
    utils::COMMON_BASH_TRAP_FUNCTIONS,
    v2::{
        builder::pod::container::{EnvVarName, EnvVarSet},
        product_logging::framework::{VectorContainerLogConfig, vector_container},
        role_group_utils::ResourceNames,
    },
};

use crate::{
    controller::build::volumes::{CONFIG_VOLUME_NAME, LOG_VOLUME_NAME},
    crd::{
        Container,
        authentication::{
            AirflowAuthenticationClassResolved, AirflowClientAuthenticationDetailsResolved,
        },
    },
};

#[derive(Snafu, Debug)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("failed to add a volume to the Pod"))]
    AddVolume {
        source: stackable_operator::builder::pod::Error,
    },

    #[snafu(display("failed to add a volume mount to the container"))]
    AddVolumeMount {
        source: stackable_operator::builder::pod::container::Error,
    },

    #[snafu(display("failed to add LDAP authentication volumes and volume mounts"))]
    LdapAuthentication { source: ldap::v1alpha1::Error },

    #[snafu(display("failed to add TLS authentication volumes and volume mounts"))]
    TlsAuthentication {
        source: stackable_operator::commons::tls_verification::TlsClientDetailsError,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

pub(crate) fn add_authentication_volumes_and_volume_mounts(
    authentication_config: &AirflowClientAuthenticationDetailsResolved,
    cb: &mut ContainerBuilder,
    pb: &mut PodBuilder,
) -> Result<()> {
    // Different authentication entries can reference the same secret
    // class or TLS certificate. It must be ensured that the volumes
    // and volume mounts are only added once in such a case.

    let mut ldap_authentication_providers = BTreeSet::new();
    let mut tls_client_credentials = BTreeSet::new();

    for auth_class_resolved in &authentication_config.authentication_classes_resolved {
        match auth_class_resolved {
            AirflowAuthenticationClassResolved::Ldap { provider } => {
                ldap_authentication_providers.insert(provider);
            }
            AirflowAuthenticationClassResolved::Oidc { provider, .. } => {
                tls_client_credentials.insert(&provider.tls);
            }
        }
    }

    for provider in ldap_authentication_providers {
        provider
            .add_volumes_and_mounts(pb, vec![cb])
            .context(LdapAuthenticationSnafu)?;
    }

    for tls in tls_client_credentials {
        tls.add_volumes_and_mounts(pb, vec![cb])
            .context(TlsAuthenticationSnafu)?;
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
pub enum GitSyncSidecarsAddition {
    Add,
    Skip,
}

/// Adds the needed git-sync init-container and (optionally) sidecar.
///
/// If the DAG is modularized we may encounter a timing issue whereby the main process
/// has started *before* all modules referenced by the DAG have been fetched by gitsync
/// and registered. This will result in ModuleNotFoundError errors. This can be avoided
/// by running a one-off git-sync process in an init-container so that all DAG
/// dependencies are fully loaded. The sidecar git-sync is then used for regular updates.
///
/// For that reason, we always add an init-container that clones the repo initially. All Pods
/// (except the Kubernetes executors) additionally use a sidecar to keep the git contents
/// up-to-date.
pub(crate) fn add_git_sync_resources(
    pb: &mut PodBuilder,
    cb: &mut ContainerBuilder,
    git_sync_resources: &git_sync::v1alpha2::GitSyncResources,
    add_sidecar_containers: &GitSyncSidecarsAddition,
) -> Result<()> {
    if add_sidecar_containers == &GitSyncSidecarsAddition::Add {
        for container in git_sync_resources.git_sync_containers.iter().cloned() {
            pb.add_container(container);
        }
    }
    for container in git_sync_resources.git_sync_init_containers.iter().cloned() {
        pb.add_init_container(container);
    }

    pb.add_volumes(git_sync_resources.git_content_volumes.to_owned())
        .context(AddVolumeSnafu)?;
    pb.add_volumes(git_sync_resources.git_ssh_volumes.to_owned())
        .context(AddVolumeSnafu)?;
    pb.add_volumes(git_sync_resources.git_ca_cert_volumes.to_owned())
        .context(AddVolumeSnafu)?;
    cb.add_volume_mounts(git_sync_resources.git_content_volume_mounts.to_owned())
        .context(AddVolumeMountSnafu)?;

    Ok(())
}

// Bounds how long an unreachable aggregator can delay the end of the Pod (Vector default: 60s).
constant!(VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS: EnvVarName = "VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS");

/// Builds the Vector log-collection sidecar container from the up-front-validated logging config.
///
/// Vector stops once the main container creates the shutdown file, see
/// [`manage_vector_shutdown_file_command`](stackable_operator::product_logging::framework::manage_vector_shutdown_file_command).
pub(crate) fn build_logging_container(
    resolved_product_image: &ResolvedProductImage,
    vector_log_config: &VectorContainerLogConfig,
    resource_names: &ResourceNames,
    extra_env_vars: EnvVarSet,
) -> K8sContainer {
    vector_container(
        Container::Vector.name(),
        resolved_product_image,
        vector_log_config,
        resource_names,
        &CONFIG_VOLUME_NAME,
        &LOG_VOLUME_NAME,
        extra_env_vars,
    )
}

/// Builds the Vector log-collection container as a native sidecar, i.e. an init container with
/// `restartPolicy: Always`, which must be added with [`PodBuilder::add_init_container`].
///
/// Unlike [`build_logging_container`], Vector ignores the shutdown file. The kubelet sends SIGTERM
/// to native sidecars after all regular containers have exited, also if they never created the
/// shutdown file (e.g. after an OOM kill). The SIGTERM is forwarded to Vector, which then sends
/// the remaining logs. If Vector crashes, the container exits and the kubelet restarts it.
///
/// FIXME: All of this belongs into [`vector_container`], but we were forced to take a shortcut :/
/// See https://github.com/stackabletech/issues/issues/860 for details.
pub(crate) fn build_native_logging_container(
    resolved_product_image: &ResolvedProductImage,
    vector_log_config: &VectorContainerLogConfig,
    resource_names: &ResourceNames,
) -> K8sContainer {
    let mut vector_container = build_logging_container(
        resolved_product_image,
        vector_log_config,
        resource_names,
        // TODO: Document why we set this env var
        EnvVarSet::new().with_value(&VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS, "10"),
    );

    vector_container.restart_policy = Some("Always".to_owned());

    // `DATA_DIR` is set by `vector_container`.
    vector_container.args = Some(vec![formatdoc! {"
        {COMMON_BASH_TRAP_FUNCTIONS}
        mkdir --parents \"$DATA_DIR\"
        prepare_signal_handlers
        /stackable/bin/vector-with-env-var-interpolation &
        wait_for_termination $!"
    }]);

    vector_container
}
