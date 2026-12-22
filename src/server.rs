//! The proxy's side of the server connection. Every request is built or completed here, so the
//! worker never decides which namespace, task queue, identity or deployment version it acts as.

use crate::{
    dispatch::{Response, Task, TaskSource},
    tasks::{InFlight, TaskKind, activity_lost, nexus_lost},
};
use anyhow::Context;
use std::time::Duration;
use temporalio_client::{
    ClientOptions, Connection,
    envconfig::LoadClientConfigProfileOptions,
    request_extensions::IsWorkerTaskLongPoll,
    tonic::{Code, Request, Status},
};
use temporalio_common::protos::temporal::api::{
    deployment::v1::WorkerDeploymentOptions,
    enums::v1::{TaskQueueKind, TaskQueueType, WorkerVersioningMode},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::*,
};
use tracing::warn;
use uuid::Uuid;

/// Deadline for a Nexus task whose request carries no Request-Timeout header.
const NEXUS_DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
const SHUTDOWN_WORKER_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct Server {
    connection: Connection,
    pub namespace: String,
    pub task_queue: String,
    pub identity: String,
    deployment: Option<WorkerDeploymentOptions>,
    /// Lets the server find this proxy's open polls when it shuts down.
    instance_key: String,
    timeout_grace: Duration,
    completes_polls: bool,
}

pub struct ServerOptions {
    pub task_queue: String,
    /// Name and build ID of the worker deployment version. Turns worker versioning on.
    pub deployment: Option<(String, String)>,
    pub timeout_grace: Duration,
}

impl Server {
    /// Connects as the SDK's environment configuration says: `TEMPORAL_*` variables over the
    /// `temporal.toml` profile. Also returns the description of the namespace.
    pub async fn connect(
        options: ServerOptions,
    ) -> anyhow::Result<(Self, DescribeNamespaceResponse)> {
        let (mut connection_options, client_options) =
            ClientOptions::load_from_config(LoadClientConfigProfileOptions::default())
                .context("loading the Temporal client configuration")?;
        let identity = format!("{}@secure-activity-proxy", std::process::id());
        connection_options.identity = identity.clone();
        let namespace = client_options.namespace;
        let target = connection_options.target.clone();
        let connection = Connection::connect(connection_options)
            .await
            .with_context(|| format!("connecting to {target}"))?;
        let info = connection
            .workflow_service()
            .describe_namespace(Request::new(DescribeNamespaceRequest {
                namespace: namespace.clone(),
                ..Default::default()
            }))
            .await
            .with_context(|| format!("describing namespace {namespace:?}"))?
            .into_inner();
        let completes_polls = info
            .namespace_info
            .as_ref()
            .and_then(|i| i.capabilities.as_ref())
            .is_some_and(|c| c.worker_poll_complete_on_shutdown);
        let server = Self {
            connection,
            namespace,
            task_queue: options.task_queue,
            identity,
            deployment: options.deployment.map(|(deployment_name, build_id)| {
                WorkerDeploymentOptions {
                    deployment_name,
                    build_id,
                    worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
                }
            }),
            instance_key: Uuid::new_v4().to_string(),
            timeout_grace: options.timeout_grace,
            completes_polls,
        };
        Ok((server, info))
    }

    fn task_queue(&self) -> TaskQueue {
        TaskQueue {
            name: self.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            normal_name: String::new(),
        }
    }

    pub async fn heartbeat(
        &self,
        task: (Vec<u8>, String),
        worker: RecordActivityTaskHeartbeatRequest,
    ) -> Result<RecordActivityTaskHeartbeatResponse, Status> {
        let (task_token, resource_id) = task;
        let request = RecordActivityTaskHeartbeatRequest {
            task_token,
            details: worker.details,
            identity: self.identity.clone(),
            namespace: self.namespace.clone(),
            resource_id,
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .record_activity_task_heartbeat(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn complete_activity(
        &self,
        task: InFlight,
        worker: RespondActivityTaskCompletedRequest,
    ) -> Result<RespondActivityTaskCompletedResponse, Status> {
        let request = RespondActivityTaskCompletedRequest {
            task_token: worker.task_token,
            result: worker.result,
            identity: self.identity.clone(),
            namespace: self.namespace.clone(),
            resource_id: task.resource_id,
            deployment_options: self.deployment.clone(),
            ..Default::default()
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .respond_activity_task_completed(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn fail_activity(
        &self,
        task: InFlight,
        worker: RespondActivityTaskFailedRequest,
    ) -> Result<RespondActivityTaskFailedResponse, Status> {
        let request = RespondActivityTaskFailedRequest {
            task_token: worker.task_token,
            failure: worker.failure,
            last_heartbeat_details: worker.last_heartbeat_details,
            cause: worker.cause,
            identity: self.identity.clone(),
            namespace: self.namespace.clone(),
            resource_id: task.resource_id,
            deployment_options: self.deployment.clone(),
            ..Default::default()
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .respond_activity_task_failed(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn cancel_activity(
        &self,
        task: InFlight,
        worker: RespondActivityTaskCanceledRequest,
    ) -> Result<RespondActivityTaskCanceledResponse, Status> {
        let request = RespondActivityTaskCanceledRequest {
            task_token: worker.task_token,
            details: worker.details,
            identity: self.identity.clone(),
            namespace: self.namespace.clone(),
            resource_id: task.resource_id,
            deployment_options: self.deployment.clone(),
            ..Default::default()
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .respond_activity_task_canceled(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn complete_nexus(
        &self,
        task: InFlight,
        worker: RespondNexusTaskCompletedRequest,
    ) -> Result<RespondNexusTaskCompletedResponse, Status> {
        let request = RespondNexusTaskCompletedRequest {
            namespace: self.namespace.clone(),
            identity: self.identity.clone(),
            task_token: worker.task_token,
            response: worker.response,
            poller_group_id: task.poller_group_id,
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .respond_nexus_task_completed(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    #[allow(deprecated)] // The worker picks `error` or `failure` by what the caller supports.
    pub async fn fail_nexus(
        &self,
        task: InFlight,
        worker: RespondNexusTaskFailedRequest,
    ) -> Result<RespondNexusTaskFailedResponse, Status> {
        let request = RespondNexusTaskFailedRequest {
            namespace: self.namespace.clone(),
            identity: self.identity.clone(),
            task_token: worker.task_token,
            error: worker.error,
            failure: worker.failure,
            poller_group_id: task.poller_group_id,
        };
        let mut service = self.connection.workflow_service();
        let response = service
            .respond_nexus_task_failed(Request::new(request))
            .await?;
        Ok(response.into_inner())
    }

    /// Reports a task no worker will answer as failed in a way the server retries.
    #[allow(deprecated)] // Every server version reads the Nexus `error` field.
    pub async fn report_lost(&self, task_token: Vec<u8>, task: InFlight, reason: &str) {
        let label = task.label.clone();
        warn!(task = %label, "Reporting the task as failed: {reason}");
        let result = match task.kind {
            TaskKind::Activity => {
                let failed = RespondActivityTaskFailedRequest {
                    task_token,
                    failure: Some(activity_lost(reason)),
                    ..Default::default()
                };
                self.fail_activity(task, failed).await.map(|_| ())
            }
            TaskKind::Nexus => {
                let failed = RespondNexusTaskFailedRequest {
                    task_token,
                    error: Some(nexus_lost(reason)),
                    ..Default::default()
                };
                self.fail_nexus(task, failed).await.map(|_| ())
            }
        };
        if let Err(e) = result
            && e.code() != Code::NotFound
        {
            warn!(error = %e, task = %label, "Could not report the task as failed");
        }
    }
}

impl TaskSource for Server {
    async fn poll(&self, kind: TaskKind) -> Result<Option<Task>, Status> {
        let mut service = self.connection.workflow_service();
        let task = match kind {
            TaskKind::Activity => {
                let mut request = Request::new(PollActivityTaskQueueRequest {
                    namespace: self.namespace.clone(),
                    task_queue: Some(self.task_queue()),
                    identity: self.identity.clone(),
                    worker_instance_key: self.instance_key.clone(),
                    deployment_options: self.deployment.clone(),
                    ..Default::default()
                });
                request.extensions_mut().insert(IsWorkerTaskLongPoll);
                let task = service
                    .poll_activity_task_queue(request)
                    .await?
                    .into_inner();
                Task {
                    inflight: InFlight::activity(&task, self.timeout_grace),
                    response: Response::Activity(Box::new(task)),
                }
            }
            TaskKind::Nexus => {
                let mut request = Request::new(PollNexusTaskQueueRequest {
                    namespace: self.namespace.clone(),
                    task_queue: Some(self.task_queue()),
                    identity: self.identity.clone(),
                    worker_instance_key: self.instance_key.clone(),
                    deployment_options: self.deployment.clone(),
                    ..Default::default()
                });
                request.extensions_mut().insert(IsWorkerTaskLongPoll);
                let task = service.poll_nexus_task_queue(request).await?.into_inner();
                Task {
                    inflight: InFlight::nexus(&task, NEXUS_DEFAULT_TIMEOUT, self.timeout_grace),
                    response: Response::Nexus(Box::new(task)),
                }
            }
        };
        // A long poll that times out answers with an empty message.
        Ok((!task.response.token().is_empty()).then_some(task))
    }

    async fn give_back(&self, task: Task) {
        let token = task.response.token().to_vec();
        self.report_lost(token, task.inflight, "it was gone when the task arrived")
            .await;
    }

    async fn complete_polls(&self) -> bool {
        if !self.completes_polls {
            return false;
        }
        let mut request = Request::new(ShutdownWorkerRequest {
            namespace: self.namespace.clone(),
            identity: self.identity.clone(),
            reason: "graceful shutdown".to_string(),
            worker_instance_key: self.instance_key.clone(),
            task_queue: self.task_queue.clone(),
            task_queue_types: vec![TaskQueueType::Activity as i32, TaskQueueType::Nexus as i32],
            ..Default::default()
        });
        request.set_timeout(SHUTDOWN_WORKER_TIMEOUT);
        match self
            .connection
            .workflow_service()
            .shutdown_worker(request)
            .await
        {
            Ok(_) => true,
            Err(e) => {
                warn!(error = %e, "Could not ask the server to complete open polls");
                false
            }
        }
    }
}
