//! Builders for individual Kubernetes resources (one module per resource type).

pub mod config_map;
pub mod executor;
pub mod listener;
pub mod pdb;
pub mod pod;
pub mod service;
pub mod statefulset;

#[cfg(test)]
pub(crate) mod test_support {
    use crate::{
        controller::{
            ValidatedCluster, dereference::DereferencedObjects, validate::validate_cluster,
        },
        crd::{
            authentication::{AirflowClientAuthenticationDetailsResolved, FlaskRolesSyncMoment},
            authorization::AirflowAuthorizationResolved,
            v1alpha2,
        },
    };

    /// As [`validated_cluster`], but `patch` may modify the parsed CR before it is validated —
    /// used to add role-level config that the base fixture does not carry.
    pub fn validated_cluster_with(
        executor_key: &str,
        executor_config: &str,
        patch: impl FnOnce(&mut serde_yaml::Value),
    ) -> ValidatedCluster {
        let cluster_yaml = r#"
        apiVersion: airflow.stackable.tech/v1alpha2
        kind: AirflowCluster
        metadata:
          name: my-airflow
          namespace: default
          uid: e6ac237d-a6d4-43a1-8135-f36506110912
        spec:
          image:
            productVersion: 3.3.2
          clusterConfig:
            loadExamples: false
            exposeConfig: false
            credentialsSecretName: airflow-admin-credentials
            metadataDatabase:
              postgresql:
                host: airflow-postgresql
                database: airflow
                credentialsSecretName: airflow-postgresql-credentials
          webservers:
            config: {}
            roleGroups:
              default:
                config: {}
          schedulers:
            config: {}
            roleGroups:
              default:
                config: {}
        "#;
        // The executor block is inserted into the parsed document rather than spliced into the
        // YAML text, so the fixture does not depend on matching the template's indentation.
        let mut cluster_value: serde_yaml::Value =
            serde_yaml::from_str(cluster_yaml).expect("the test CR is valid YAML");
        cluster_value["spec"]
            .as_mapping_mut()
            .expect("the test CR has a spec mapping")
            .insert(
                executor_key.into(),
                serde_yaml::from_str(executor_config).expect("the executor config is valid YAML"),
            );

        patch(&mut cluster_value);

        let cluster: v1alpha2::AirflowCluster =
            serde_yaml::with::singleton_map_recursive::deserialize(cluster_value)
                .expect("the test CR deserialises");

        validate_cluster(&cluster, "oci.stackable.tech/sdp", dereferenced_objects())
            .expect("test cluster validates")
    }

    /// The resolved external objects a test cluster is validated against: no AuthenticationClasses
    /// and no OPA authorization, so validation depends on the CR alone.
    pub fn dereferenced_objects() -> DereferencedObjects {
        DereferencedObjects {
            authentication_config: AirflowClientAuthenticationDetailsResolved {
                authentication_classes_resolved: vec![],
                user_registration: true,
                user_registration_role: "Public".to_string(),
                sync_roles_at: FlaskRolesSyncMoment::default(),
            },
            authorization_config: AirflowAuthorizationResolved { opa: None },
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::k8s_openapi::api::core::v1::ServiceAccount;

    use crate::{
        controller::build::resource::{
            statefulset::build_server_rolegroup_statefulset, test_support::validated_cluster_with,
        },
        crd::AirflowRole,
    };

    /// Asserts that `script` runs `set +x`, without a later `set -x`, before the first line
    /// containing `needle`.
    ///
    /// The containers run under `bash -x`, which prints every command with its variables
    /// expanded.
    /// Anything that reads a secret must have xtrace set to off.
    ///
    /// Panics if no line contains `needle`.
    fn assert_not_traced(script: &str, needle: &str) {
        let lines: Vec<&str> = script.lines().map(str::trim).collect();
        let position = lines
            .iter()
            .position(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("no line contains {needle:?} in:\n{script}"));
        let last_toggle = lines[..position]
            .iter()
            .rev()
            .find(|line| matches!(**line, "set +x" | "set -x"));

        assert_eq!(
            last_toggle,
            Some(&"set +x"),
            "{needle:?} is traced in:\n{script}"
        );
    }

    #[rstest]
    #[case::airflow_3x("3.3.2")]
    #[case::airflow_2x("2.9.3")]
    fn admin_password_is_not_traced(#[case] product_version: &str) {
        let cluster = validated_cluster_with(
            "celeryExecutors",
            "{config: {}, roleGroups: {}}",
            |cluster| {
                cluster["spec"]["image"]["productVersion"] =
                    serde_yaml::Value::from(product_version);
            },
        );

        let rg_configs = cluster
            .role_groups
            .get(&AirflowRole::Scheduler)
            .expect("scheduler role must exist");
        let (rg_name, rg_config) = rg_configs
            .first_key_value()
            .expect("at least one role group must exist");
        let sts = build_server_rolegroup_statefulset(
            &cluster,
            &AirflowRole::Scheduler,
            rg_name,
            rg_config,
            &rg_config.config.logging,
            &ServiceAccount::default(),
        )
        .expect("must be able to build StatefulSet");

        let args = sts
            .spec
            .as_ref()
            .expect("the StatefulSet has a spec")
            .template
            .spec
            .as_ref()
            .expect("the Pod template has a spec")
            .containers
            .iter()
            .find(|container| container.name == "airflow")
            .expect("the airflow container exists")
            .args
            .as_ref()
            .expect("the airflow container has args")
            .join("\n");

        assert_not_traced(&args, "$ADMIN_PASSWORD");
    }
}
