//! Bookkeeping for the tasks a worker process holds: their hard deadlines, and the failures the
//! host reports for them when it has to kill the process.

use std::{
    collections::HashMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use temporalio_common::protos::temporal::api::{
    enums::v1::NexusHandlerErrorRetryBehavior,
    failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    nexus::v1::{Failure as NexusFailure, HandlerError},
    workflowservice::v1::{
        PollActivityTaskQueueResponse, PollNexusTaskQueueResponse,
        RespondActivityTaskFailedRequest, RespondNexusTaskFailedRequest,
    },
};

/// Failure type the host puts on activities it fails because their worker process died.
pub const WORKER_LOST_FAILURE_TYPE: &str = "SecureActivityWorkerLost";
const FAILURE_SOURCE: &str = "temporal-secure-activity-proxy";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskKind {
    Activity,
    Nexus,
}

/// A task the worker process holds, keyed by its task token.
#[derive(Debug)]
pub struct InFlight {
    pub kind: TaskKind,
    /// For logs: activity type and id, or Nexus service and operation.
    pub label: String,
    /// Start-to-close, time left to schedule-to-close, or the Nexus request deadline, plus grace.
    deadline: Option<Instant>,
    /// Heartbeat timeout plus grace, restarted on each heartbeat.
    heartbeat_timeout: Option<Duration>,
    heartbeat_deadline: Option<Instant>,
}

impl InFlight {
    pub fn activity(task: &PollActivityTaskQueueResponse, grace: Duration) -> Self {
        let now = Instant::now();
        let start_to_close = task
            .start_to_close_timeout
            .as_ref()
            .and_then(|d| to_duration(d.seconds, d.nanos));
        let schedule_to_close_left = match (
            task.schedule_to_close_timeout
                .as_ref()
                .and_then(|d| to_duration(d.seconds, d.nanos)),
            task.scheduled_time
                .as_ref()
                .and_then(|t| to_system_time(t.seconds, t.nanos)),
        ) {
            (Some(timeout), Some(scheduled)) => Some(
                (scheduled + timeout)
                    .duration_since(SystemTime::now())
                    .unwrap_or_default(),
            ),
            _ => None,
        };
        let limit = match (start_to_close, schedule_to_close_left) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let heartbeat_timeout = task
            .heartbeat_timeout
            .as_ref()
            .and_then(|d| to_duration(d.seconds, d.nanos))
            .map(|t| t + grace);
        Self {
            kind: TaskKind::Activity,
            label: format!(
                "activity {} ({})",
                task.activity_type
                    .as_ref()
                    .map(|t| t.name.as_str())
                    .unwrap_or("?"),
                task.activity_id
            ),
            deadline: limit.map(|l| now + l + grace),
            heartbeat_timeout,
            heartbeat_deadline: heartbeat_timeout.map(|t| now + t),
        }
    }

    pub fn nexus(
        task: &PollNexusTaskQueueResponse,
        default_timeout: Duration,
        grace: Duration,
    ) -> Self {
        let request = task.request.as_ref();
        let timeout = request
            .and_then(|r| {
                r.header
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("request-timeout"))
                    .and_then(|(_, v)| parse_nexus_duration(v))
            })
            .unwrap_or(default_timeout);
        let operation = request
            .and_then(|r| r.variant.as_ref())
            .map(|v| {
                use temporalio_common::protos::temporal::api::nexus::v1::request::Variant;
                match v {
                    Variant::StartOperation(s) => format!("start {}/{}", s.service, s.operation),
                    Variant::CancelOperation(c) => format!("cancel {}/{}", c.service, c.operation),
                }
            })
            .unwrap_or_else(|| "?".to_string());
        Self {
            kind: TaskKind::Nexus,
            label: format!("Nexus {operation}"),
            deadline: Some(Instant::now() + timeout + grace),
            heartbeat_timeout: None,
            heartbeat_deadline: None,
        }
    }

    pub fn heartbeat(&mut self) {
        if let Some(timeout) = self.heartbeat_timeout {
            self.heartbeat_deadline = Some(Instant::now() + timeout);
        }
    }

    /// Why the task has run out of time, if it has.
    pub fn expired(&self, now: Instant) -> Option<&'static str> {
        if self.deadline.is_some_and(|d| now >= d) {
            Some("its timeout")
        } else if self.heartbeat_deadline.is_some_and(|d| now >= d) {
            Some("its heartbeat timeout")
        } else {
            None
        }
    }
}

pub type InFlightMap = HashMap<Vec<u8>, InFlight>;

/// A retryable failure for an activity whose worker process the host killed or lost.
pub fn activity_lost(
    namespace: &str,
    identity: &str,
    task_token: Vec<u8>,
    reason: &str,
) -> RespondActivityTaskFailedRequest {
    RespondActivityTaskFailedRequest {
        namespace: namespace.to_string(),
        identity: identity.to_string(),
        task_token,
        failure: Some(Failure {
            message: format!("The activity's worker process stopped: {reason}"),
            source: FAILURE_SOURCE.to_string(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: WORKER_LOST_FAILURE_TYPE.to_string(),
                    non_retryable: false,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A retryable handler error for a Nexus task whose worker process the host killed or lost.
#[allow(deprecated)]
pub fn nexus_lost(
    namespace: &str,
    identity: &str,
    task_token: Vec<u8>,
    reason: &str,
) -> RespondNexusTaskFailedRequest {
    RespondNexusTaskFailedRequest {
        namespace: namespace.to_string(),
        identity: identity.to_string(),
        task_token,
        error: Some(HandlerError {
            error_type: "INTERNAL".to_string(),
            failure: Some(NexusFailure {
                message: format!("The Nexus handler's worker process stopped: {reason}"),
                ..Default::default()
            }),
            retry_behavior: NexusHandlerErrorRetryBehavior::Retryable as i32,
        }),
        ..Default::default()
    }
}

fn to_duration(seconds: i64, nanos: i32) -> Option<Duration> {
    if seconds < 0 || nanos < 0 || (seconds == 0 && nanos == 0) {
        return None;
    }
    Some(Duration::new(seconds as u64, nanos as u32))
}

fn to_system_time(seconds: i64, nanos: i32) -> Option<SystemTime> {
    if seconds < 0 || nanos < 0 {
        return None;
    }
    Some(UNIX_EPOCH + Duration::new(seconds as u64, nanos as u32))
}

/// Parses a Nexus header duration such as `10s`, `1.5s`, `250ms` or `2m`.
pub fn parse_nexus_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    let (num, unit) = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .map(|i| s.split_at(i))?;
    let value: f64 = num.parse().ok()?;
    let secs = match unit {
        "ms" => value / 1000.0,
        "s" => value,
        "m" => value * 60.0,
        "h" => value * 3600.0,
        _ => return None,
    };
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs))
}

/// Parses a command line duration: the Nexus forms above, or a bare number of seconds.
pub fn parse_cli_duration(s: &str) -> Result<Duration, String> {
    if let Ok(secs) = s.parse::<u64>() {
        return Ok(Duration::from_secs(secs));
    }
    parse_nexus_duration(s).ok_or_else(|| format!("invalid duration {s:?}, use e.g. 500ms, 5s, 2m"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations() {
        assert_eq!(parse_nexus_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(
            parse_nexus_duration("250ms"),
            Some(Duration::from_millis(250))
        );
        assert_eq!(
            parse_nexus_duration("1.5s"),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(parse_nexus_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_nexus_duration("soon"), None);
        assert_eq!(parse_cli_duration("7"), Ok(Duration::from_secs(7)));
    }

    #[test]
    fn activity_deadline_is_the_smaller_timeout_plus_grace() {
        use prost_types::{Duration as PDuration, Timestamp};
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let task = PollActivityTaskQueueResponse {
            task_token: b"t".to_vec(),
            start_to_close_timeout: Some(PDuration {
                seconds: 60,
                nanos: 0,
            }),
            // Scheduled 50s ago with a 55s schedule-to-close: about 5s left.
            schedule_to_close_timeout: Some(PDuration {
                seconds: 55,
                nanos: 0,
            }),
            scheduled_time: Some(Timestamp {
                seconds: now.as_secs() as i64 - 50,
                nanos: 0,
            }),
            heartbeat_timeout: Some(PDuration {
                seconds: 2,
                nanos: 0,
            }),
            ..Default::default()
        };
        let mut f = InFlight::activity(&task, Duration::from_secs(1));
        let start = Instant::now();
        assert_eq!(f.expired(start), None);
        assert_eq!(
            f.expired(start + Duration::from_secs(4)),
            Some("its heartbeat timeout")
        );
        f.heartbeat();
        assert_eq!(
            f.expired(Instant::now() + Duration::from_millis(2500)),
            None
        );
        assert_eq!(
            f.expired(start + Duration::from_secs(7)),
            Some("its timeout")
        );
    }
}
