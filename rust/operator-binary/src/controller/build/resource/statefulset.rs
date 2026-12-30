use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::{
        meta::ObjectMetaBuilder,
        pod::{
            PodBuilder, resources::ResourceRequirementsBuilder,
            security::PodSecurityContextBuilder, volume::VolumeBuilder,
        },
    },
    constants::RESTART_CONTROLLER_ENABLED_LABEL,
    k8s_openapi::{
        DeepMerge,
        api::{
            apps::v1::{StatefulSet, StatefulSetSpec},
            core::v1::{PersistentVolumeClaim, Probe, TCPSocketAction},
        },
        apimachinery::pkg::{apis::meta::v1::LabelSelector, util::intstr::IntOrString},
    },
    kube::api::ObjectMeta,
    kvp::Annotation,
    utils::COMMON_BASH_TRAP_FUNCTIONS,
    v2::{
        builder::pod::{
            container::{EnvVarSet, new_container_builder},
            volume::{ListenerReference, listener_operator_volume_source_builder_build_pvc},
        },
        product_logging::framework::STACKABLE_LOG_DIR,
        rbac::RbacResourceNames,
        types::operator::RoleGroupName,
    },
};

use crate::{
    controller::{
        AirflowRoleGroupConfig, ValidatedCluster, ValidatedLogging,
        build::{
            graceful_shutdown::add_graceful_shutdown_config,
            object_meta,
            properties::env_vars,
            recommended_labels_for_role_group_resources,
            recommended_labels_for_unversioned_role_group_resources,
            resource::{
                pod::{
                    GitSyncSidecarsAddition, add_authentication_volumes_and_volume_mounts,
                    add_git_sync_resources, build_logging_container,
                },
                service::stateful_set_service_name,
            },
            role_group_selector,
            volumes::{self, CONFIG_VOLUME_NAME, LOG_CONFIG_VOLUME_NAME, LOG_VOLUME_NAME},
        },
    },
    crd::{
        AirflowExecutor, AirflowRole, CONFIG_PATH, Container, HTTP_PORT_NAME, LISTENER_PVC_NAME,
        LISTENER_VOLUME_DIR, LOG_CONFIG_DIR, METRICS_CONTAINER_NAME, METRICS_PORT,
        METRICS_PORT_NAME, TEMPLATE_LOCATION, TEMPLATE_VOLUME_NAME,
    },
};

#[derive(Snafu, Debug)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("failed to configure graceful shutdown"))]
    GracefulShutdown {
        source: crate::controller::build::graceful_shutdown::Error,
    },

    #[snafu(display("failed to add needed volume"))]
    AddVolume {
        source: stackable_operator::builder::pod::Error,
    },

    #[snafu(display("failed to add needed volumeMount"))]
    AddVolumeMount {
        source: stackable_operator::builder::pod::container::Error,
    },

    #[snafu(display("failed to build shared pod resources"))]
    Pod {
        source: crate::controller::build::resource::pod::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

fn build_rolegroup_metadata(
    cluster: &ValidatedCluster,
    role: &AirflowRole,
    role_group_name: &RoleGroupName,
    name: String,
) -> ObjectMeta {
    object_meta(
        cluster,
        name,
        recommended_labels_for_role_group_resources(cluster, role, role_group_name),
    )
    .with_label(RESTART_CONTROLLER_ENABLED_LABEL.clone())
    .build()
}

/// The rolegroup [`StatefulSet`] runs the rolegroup, as configured by the administrator.
pub fn build_server_rolegroup_statefulset(
    validated_cluster: &ValidatedCluster,
    airflow_role: &AirflowRole,
    role_group_name: &RoleGroupName,
    validated_rg_config: &AirflowRoleGroupConfig,
    logging: &ValidatedLogging,
) -> Result<StatefulSet> {
    let merged_airflow_config = &validated_rg_config.config;
    let env_overrides = &validated_rg_config.env_overrides;
    // The git-sync resources were resolved up-front during validation; read them off the validated
    // config rather than reconstructing them here.
    let git_sync_resources = &merged_airflow_config.git_sync_resources;

    let resolved_product_image = &validated_cluster.image;
    let authentication_config = &validated_cluster.cluster_config.authentication_config;
    let executor = &validated_cluster.cluster_config.executor;

    let mut pb = PodBuilder::new();
    let resource_names = validated_cluster.role_group_resource_names(airflow_role, role_group_name);

    let recommended_object_labels = recommended_labels_for_role_group_resources(
        validated_cluster,
        airflow_role,
        role_group_name,
    );
    // The PVC template is immutable once deployed, so its labels must stay stable.
    let unversioned_recommended_labels = recommended_labels_for_unversioned_role_group_resources(
        validated_cluster,
        airflow_role,
        role_group_name,
    );

    let pb_metadata = ObjectMetaBuilder::new()
        .with_labels(recommended_object_labels)
        .with_annotation(
            Annotation::try_from((
                "kubectl.kubernetes.io/default-container",
                format!("{}", Container::Airflow),
            ))
            .expect("static annotation is always valid"),
        )
        .build();

    pb.metadata(pb_metadata)
        .image_pull_secrets_from_product_image(resolved_product_image)
        .affinity(&merged_airflow_config.affinity)
        .service_account_name(
            validated_cluster
                .cluster_resource_names()
                .service_account_name()
                .to_string(),
        )
        .security_context(
            PodSecurityContextBuilder::with_stackable_defaults()
                .fs_group(1000)
                .build(),
        );

    let mut airflow_container = new_container_builder(Container::Airflow.name());

    add_graceful_shutdown_config(merged_airflow_config.graceful_shutdown_timeout, &mut pb)
        .context(GracefulShutdownSnafu)?;

    let mut airflow_container_args = Vec::new();
    airflow_container_args.extend(
        airflow_role.get_commands(validated_cluster, &merged_airflow_config.containerdebug),
    );

    airflow_container
        .image_from_product_image(resolved_product_image)
        .resources(merged_airflow_config.resources.clone().into())
        .command(vec![
            "/bin/bash".to_string(),
            "-x".to_string(),
            "-euo".to_string(),
            "pipefail".to_string(),
            "-c".to_string(),
        ])
        .args(vec![airflow_container_args.join("\n")]);

    airflow_container.add_env_vars(env_vars::build_airflow_statefulset_envs(
        validated_cluster,
        airflow_role,
        env_overrides,
        git_sync_resources,
    ));

    // Statically named operator mounts first: their names and paths are distinct constants, so
    // they cannot collide with each other. Everything derived from user input (authentication,
    // user-supplied mounts) is added afterwards and stays fallible.
    airflow_container
        .add_volume_mount(&*CONFIG_VOLUME_NAME, CONFIG_PATH)
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(&*LOG_CONFIG_VOLUME_NAME, LOG_CONFIG_DIR)
        .expect("The mount paths are statically defined and there should be no duplicates.")
        .add_volume_mount(&*LOG_VOLUME_NAME, STACKABLE_LOG_DIR)
        .expect("The mount paths are statically defined and there should be no duplicates.");

    if let AirflowExecutor::KubernetesExecutors { .. } = executor {
        airflow_container
            .add_volume_mount(&*TEMPLATE_VOLUME_NAME, TEMPLATE_LOCATION)
            .expect("The mount paths are statically defined and there should be no duplicates.");
    }

    // for roles with an http endpoint
    if let Some(http_port) = airflow_role.get_http_port() {
        let http_port = i32::from(http_port);
        let probe = Probe {
            tcp_socket: Some(TCPSocketAction {
                port: IntOrString::Int(http_port),
                ..TCPSocketAction::default()
            }),
            initial_delay_seconds: Some(60),
            period_seconds: Some(10),
            failure_threshold: Some(6),
            ..Probe::default()
        };
        airflow_container.readiness_probe(probe.clone());
        airflow_container.liveness_probe(probe);
        airflow_container.add_container_port(HTTP_PORT_NAME, http_port);
    }

    let mut pvcs: Option<Vec<PersistentVolumeClaim>> = None;

    if let Some(listener_group_name) = validated_cluster.group_listener_name(airflow_role) {
        // Listener endpoints for the Webserver role will use persistent volumes
        // so that load balancers can hard-code the target addresses. This will
        // be the case even when no class is set (and the value defaults to
        // cluster-internal) as the address should still be consistent.
        let pvc = listener_operator_volume_source_builder_build_pvc(
            &ListenerReference::Listener(listener_group_name.clone()),
            &unversioned_recommended_labels,
            &LISTENER_PVC_NAME,
        );
        pvcs = Some(vec![pvc]);

        airflow_container
            .add_volume_mount(&*LISTENER_PVC_NAME, LISTENER_VOLUME_DIR)
            .expect("The mount paths are statically defined and there should be no duplicates.");
    }

    // Statically named operator volumes first, for the same reason.
    pb.add_volumes(volumes::create_volumes(
        resource_names.role_group_config_map().as_ref(),
        &logging.product_container,
    ))
    .expect("The volume names are statically defined and there should be no duplicates.");

    if let AirflowExecutor::KubernetesExecutors { .. } = executor {
        pb.add_volume(
            VolumeBuilder::new(&*TEMPLATE_VOLUME_NAME)
                .with_config_map(validated_cluster.executor_template_configmap_name())
                .build(),
        )
        .expect("The volume names are statically defined and there should be no duplicates.");
    }

    // Authentication mounts and volumes next: their names derive from the AuthenticationClass
    // contents, so a collision with the static names above surfaces as an error, not a panic.
    add_authentication_volumes_and_volume_mounts(
        authentication_config,
        &mut airflow_container,
        &mut pb,
    )
    .context(PodSnafu)?;

    // User-supplied mounts can collide with the operator-managed ones above, so this stays fallible.
    airflow_container
        .add_volume_mounts(validated_cluster.volume_mounts())
        .context(AddVolumeMountSnafu)?;

    add_git_sync_resources(
        &mut pb,
        &mut airflow_container,
        git_sync_resources,
        // We need a git-sync sidecar to keep the git contents up-to-date
        &GitSyncSidecarsAddition::Add,
    )
    .context(PodSnafu)?;

    // Mount the OpenLineage TLS CA certificate (only present when a SecretClass CA is configured).
    if let Some(lineage) = &validated_cluster.cluster_config.lineage {
        airflow_container
            .add_volume_mounts(lineage.volume_mounts.clone())
            .context(AddVolumeMountSnafu)?;
        pb.add_volumes(lineage.volumes.clone())
            .context(AddVolumeSnafu)?;
    }

    validated_cluster
        .metadata_database_connection_details()
        .add_to_container(&mut airflow_container);
    if let Some((celery_result_backend, celery_broker)) =
        validated_cluster.celery_database_connection_details()
    {
        celery_result_backend.add_to_container(&mut airflow_container);
        celery_broker.add_to_container(&mut airflow_container);
    }

    pb.add_container(airflow_container.build());

    let metrics_container = new_container_builder(&METRICS_CONTAINER_NAME)
        .image_from_product_image(resolved_product_image)
        .command(vec![
            "/bin/bash".to_string(),
            "-x".to_string(),
            "-euo".to_string(),
            "pipefail".to_string(),
            "-c".to_string(),
        ])
        .args(vec![
            [
                COMMON_BASH_TRAP_FUNCTIONS.to_string(),
                "prepare_signal_handlers".to_string(),
                "/stackable/statsd_exporter &".to_string(),
                "wait_for_termination $!".to_string(),
            ]
            .join("\n"),
        ])
        .add_container_port(METRICS_PORT_NAME, METRICS_PORT.into())
        .resources(
            ResourceRequirementsBuilder::new()
                .with_cpu_request("100m")
                .with_cpu_limit("200m")
                .with_memory_request("64Mi")
                .with_memory_limit("64Mi")
                .build(),
        )
        .build();
    pb.add_container(metrics_container);

    // User-supplied volumes last (fallible); operator-managed and authentication volumes were
    // added above.
    pb.add_volumes(validated_cluster.volumes().clone())
        .context(AddVolumeSnafu)?;

    if let Some(vector_log_config) = &logging.vector_container {
        pb.add_container(build_logging_container(
            resolved_product_image,
            vector_log_config,
            &resource_names,
            EnvVarSet::new(),
        ));
    }
    let mut pod_template = pb.build_template();
    pod_template.merge_from(validated_rg_config.pod_overrides.clone());

    let metadata = build_rolegroup_metadata(
        validated_cluster,
        airflow_role,
        role_group_name,
        resource_names.stateful_set_name().to_string(),
    );

    let statefulset_match_labels =
        role_group_selector(validated_cluster, airflow_role, role_group_name);

    let statefulset_spec = StatefulSetSpec {
        pod_management_policy: Some(
            match airflow_role {
                AirflowRole::Scheduler => {
                    "OrderedReady" // Scheduler pods should start after another, since part of their startup phase is initializing the database, see crd/src/lib.rs
                }
                AirflowRole::Webserver
                | AirflowRole::Worker
                | AirflowRole::DagProcessor
                | AirflowRole::Triggerer => "Parallel",
            }
            .to_string(),
        ),
        replicas: validated_rg_config.replicas.map(i32::from),
        selector: LabelSelector {
            match_labels: Some(statefulset_match_labels.into()),
            ..LabelSelector::default()
        },
        service_name: stateful_set_service_name(validated_cluster, airflow_role, role_group_name),
        template: pod_template,
        volume_claim_templates: pvcs,
        ..StatefulSetSpec::default()
    };

    Ok(StatefulSet {
        metadata,
        spec: Some(statefulset_spec),
        status: None,
    })
}
