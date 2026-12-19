// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::time::Duration;

use integration::harness::TestBinaryError;
use tokio::time::{Instant, sleep_until, timeout};

mod container;
mod failure;
mod sink;

pub use container::{OpenSearchOps, fixture_index_name};
pub use failure::OpenSearchFailureFixture;
pub use sink::{
    OpenSearchAliasSinkFixture, OpenSearchAtLeastOnceSinkFixture, OpenSearchIdFieldSinkFixture,
    OpenSearchSinkFixture, SINK_CONSUMER_GROUP,
};

/// Runs `probe`, with a `POLL_INTERVAL` pause between probes, until it returns
/// `Ok` or `POLL_TIMEOUT` has passed. A probe returns `Err` with why the
/// condition does not hold yet. One still running after `PROBE_TIMEOUT`, or at
/// the deadline when that comes first, is cancelled, so the poll stops at the
/// deadline. An `Ok` seen only after the deadline counts as a late answer,
/// not as success. The error reads `after the <POLL_TIMEOUT> deadline,
/// <reason>`, where the reason is the last answer a probe returned, or notes
/// that the final probe got none.
pub async fn poll_until<T, F, Fut>(mut probe: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, String>>,
{
    let deadline = Instant::now() + POLL_TIMEOUT;
    let mut last_answer: Option<String> = None;
    let mut probe_timeout = PROBE_TIMEOUT.min(POLL_TIMEOUT);
    loop {
        let answered = match timeout(probe_timeout, probe()).await {
            // `timeout` polls the probe before the probe's timer, so a task
            // that wakes after the deadline still sees the probe's `Ok`.
            Ok(Ok(value)) if Instant::now() <= deadline => return Ok(value),
            Ok(Ok(_)) => {
                last_answer = Some("the last probe succeeded only after the deadline".to_string());
                true
            }
            Ok(Err(reason)) => {
                last_answer = Some(reason);
                true
            }
            Err(_) => false,
        };
        sleep_until(deadline.min(Instant::now() + POLL_INTERVAL)).await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let by_deadline = if probe_timeout < PROBE_TIMEOUT {
                " by the deadline"
            } else {
                ""
            };
            let reason = match (answered, last_answer) {
                (true, Some(answer)) => answer,
                (_, Some(answer)) => format!(
                    "the last probe was cut off{by_deadline} after {probe_timeout:?} with no answer, and before that {answer}"
                ),
                (_, None) => format!(
                    "no probe answered, and the last was cut off{by_deadline} after {probe_timeout:?}"
                ),
            };
            return Err(format!("after the {POLL_TIMEOUT:?} deadline, {reason}"));
        }
        probe_timeout = PROBE_TIMEOUT.min(remaining);
    }
}

/// A fixture error as a probe's reason. `InvalidState` would otherwise print
/// its "Invalid state:" prefix inside the caller's own `InvalidState`.
pub fn probe_reason(error: TestBinaryError) -> String {
    if let TestBinaryError::InvalidState { message } = error {
        message
    } else {
        error.to_string()
    }
}

/// One wait budget for every poll in this suite, long enough for a restarted
/// sink to reopen and redeliver on a slow runner.
const POLL_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Caps one probe, so a stalled request costs a few seconds of the budget
/// rather than all of it, whatever timeout and retries its client has. Above
/// the at most 7s of backoff between `create_http_client`'s three retries, so
/// a transient status that is answered quickly reaches the probe's reason. The
/// `POLL_TIMEOUT` deadline can cut the last probe shorter, so a probe started
/// in the last 10s has less than that headroom.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests {
    use std::{future::pending, time::Duration};

    use tokio::time::{Instant, advance, sleep};

    use super::{POLL_INTERVAL, POLL_TIMEOUT, PROBE_TIMEOUT, poll_until};

    // The expected times below assume probes that start on whole intervals.
    const _: () = assert!(
        POLL_TIMEOUT
            .as_millis()
            .is_multiple_of(POLL_INTERVAL.as_millis())
    );

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_never_answers_should_give_up_at_the_deadline() {
        let started = Instant::now();

        let result = poll_until(pending::<Result<(), String>>).await;

        // Two full probes and their pauses leave 30s - 2 * (10s + 100ms).
        assert_eq!(
            result,
            Err(
                "after the 30s deadline, no probe answered, and the last was cut off by the deadline after 9.8s"
                    .to_string()
            )
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_stops_answering_should_keep_its_last_answer() {
        let started = Instant::now();
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let call = calls;
            async move {
                if call <= 2 {
                    Err::<(), String>(format!("answer {call}"))
                } else {
                    pending().await
                }
            }
        })
        .await;

        // Two answers, two full probes and four pauses leave 30s - 2 * 10s - 4 * 100ms.
        assert_eq!(
            result,
            Err("after the 30s deadline, the last probe was cut off by the deadline after 9.6s with no answer, and before that answer 2".to_string())
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_keeps_answering_should_report_its_last_answer() {
        let started = Instant::now();
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let call = calls;
            async move { Err::<(), String>(format!("answer {call}")) }
        })
        .await;

        assert!(calls > 1, "the probe should run more than once");
        assert_eq!(
            result,
            Err(format!("after the 30s deadline, answer {calls}"))
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_succeeds_after_failing_should_return_its_value() {
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let attempt = calls;
            async move {
                if attempt < 3 {
                    Err(format!("attempt {attempt} is not ready"))
                } else {
                    Ok(attempt)
                }
            }
        })
        .await;

        assert_eq!(result, Ok(3));
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_answers_just_before_the_deadline_should_return_its_value() {
        let started = Instant::now();

        let result = poll_until(|| async move {
            if started.elapsed() < POLL_TIMEOUT.checked_sub(Duration::from_secs(1)).unwrap() {
                return Err::<(), String>("not yet".to_string());
            }
            sleep(Duration::from_millis(500)).await;
            Ok(())
        })
        .await;

        assert_eq!(result, Ok(()));
        assert_eq!(
            started.elapsed(),
            POLL_TIMEOUT
                .checked_sub(Duration::from_millis(500))
                .unwrap()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_would_answer_after_the_deadline_should_fail_at_the_deadline() {
        let started = Instant::now();

        let result = poll_until(|| async move {
            if started.elapsed() < POLL_TIMEOUT.checked_sub(Duration::from_secs(1)).unwrap() {
                return Err::<(), String>("not yet".to_string());
            }
            // Under `PROBE_TIMEOUT`, so only the deadline can cut this probe off.
            sleep(PROBE_TIMEOUT.checked_sub(Duration::from_secs(1)).unwrap()).await;
            Ok(())
        })
        .await;

        assert_eq!(
            result,
            Err("after the 30s deadline, the last probe was cut off by the deadline after 1s with no answer, and before that not yet".to_string())
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    // The deadline itself still counts as in time.
    #[tokio::test(start_paused = true)]
    async fn given_probe_when_its_success_is_seen_at_the_deadline_should_return_its_value() {
        let started = Instant::now();

        let result = poll_until(|| async {
            advance(POLL_TIMEOUT).await;
            Ok::<_, String>(())
        })
        .await;

        assert_eq!(result, Ok(()));
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    // Moving the clock inside the probe stands in for a task that wakes late:
    // when it runs again, the probe has answered and the probe's timer has
    // fired.
    #[tokio::test(start_paused = true)]
    async fn given_probe_when_its_success_is_seen_late_should_fail_after_the_deadline() {
        let wake_delay = POLL_TIMEOUT + Duration::from_secs(1);
        let started = Instant::now();

        let result = poll_until(|| async {
            advance(wake_delay).await;
            Ok::<_, String>(())
        })
        .await;

        assert_eq!(
            result,
            Err(
                "after the 30s deadline, the last probe succeeded only after the deadline"
                    .to_string()
            )
        );
        assert_eq!(started.elapsed(), wake_delay);
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_the_deadline_leaves_it_little_time_should_report_the_cut_off() {
        let started = Instant::now();
        let slow_from = POLL_TIMEOUT
            .checked_sub(Duration::from_millis(200))
            .unwrap();
        let silent_from = POLL_TIMEOUT
            .checked_sub(Duration::from_millis(100))
            .unwrap();

        let result = poll_until(|| async move {
            let elapsed = started.elapsed();
            if elapsed < slow_from {
                return Err::<(), String>("not yet".to_string());
            }
            if elapsed >= silent_from {
                return pending().await;
            }
            sleep(Duration::from_millis(50)).await;
            Err("slow answer".to_string())
        })
        .await;

        // The slow answer and its pause end 50ms before the deadline.
        assert_eq!(
            result,
            Err("after the 30s deadline, the last probe was cut off by the deadline after 50ms with no answer, and before that slow answer".to_string())
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_its_own_timeout_cuts_the_last_one_should_not_name_the_deadline() {
        let started = Instant::now();
        // The last probe that still gets the whole `PROBE_TIMEOUT`.
        let silent_from = POLL_TIMEOUT
            .checked_sub(PROBE_TIMEOUT)
            .and_then(|start| start.checked_sub(POLL_INTERVAL))
            .unwrap();

        let result = poll_until(|| async move {
            if started.elapsed() < silent_from {
                return Err::<(), String>("not yet".to_string());
            }
            pending().await
        })
        .await;

        assert_eq!(
            result,
            Err("after the 30s deadline, the last probe was cut off after 10s with no answer, and before that not yet".to_string())
        );
        assert_eq!(started.elapsed(), POLL_TIMEOUT);
    }
}
