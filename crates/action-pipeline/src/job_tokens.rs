use jobserver::{Acquired, Client, HelperThread};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tracing::{debug, warn};

/// Shares a GNU make jobserver inherited from the environment (`MAKEFLAGS`,
/// `CARGO_MAKEFLAGS` or `MFLAGS`) with the pipeline's jobs, the way cargo does:
/// the first running job uses moon's implicit token, and every other job holds
/// a token from the jobserver while it runs. Tasks inherit the variable, so
/// tools that speak the protocol (make, ninja, cargo) draw from the same pool.
pub struct JobTokens {
    helper: HelperThread,
    state: Arc<Mutex<State>>,
    notify: Arc<Notify>,
}

#[derive(Default)]
struct State {
    implicit_taken: bool,
    tokens: Vec<Acquired>,
    waiters: usize,
    requested: usize,
}

/// Held by a job while it runs; gives its token back when dropped.
pub struct JobToken {
    token: Option<Acquired>,
    state: Arc<Mutex<State>>,
    notify: Arc<Notify>,
}

impl JobTokens {
    /// Connects to the jobserver in the environment, if there is one.
    pub fn from_env() -> Option<Self> {
        // SAFETY: the fifo form opens a path, and the pipe form duplicates the
        // inherited descriptors, leaving the originals to the task processes.
        let env = unsafe { Client::from_env_ext(false) };

        match env.client {
            Ok(client) => {
                debug!(var = ?env.var, "Using the jobserver from the environment");

                Self::new(client)
                    .inspect_err(|error| warn!("Unable to use the jobserver: {error}"))
                    .ok()
            }
            Err(error) => {
                if env.var.is_some() {
                    debug!("Ignoring the jobserver in the environment: {error}");
                }

                None
            }
        }
    }

    pub fn new(client: Client) -> std::io::Result<Self> {
        let state = Arc::new(Mutex::new(State::default()));
        let notify = Arc::new(Notify::new());
        let helper = {
            let state = Arc::clone(&state);
            let notify = Arc::clone(&notify);

            client.into_helper_thread(move |token| {
                let Ok(token) = token else {
                    return;
                };
                let mut state = state.lock().unwrap();
                state.requested -= 1;

                // A job that asked for it may have taken the implicit token
                // meanwhile, so give it straight back instead of hoarding it
                if state.waiters > 0 {
                    state.tokens.push(token);
                    notify.notify_one();
                }
            })?
        };

        Ok(Self {
            helper,
            state,
            notify,
        })
    }

    pub async fn acquire(&self) -> JobToken {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);

            {
                let mut state = self.state.lock().unwrap();

                if !state.implicit_taken {
                    state.implicit_taken = true;

                    return self.token(None);
                }

                if let Some(token) = state.tokens.pop() {
                    return self.token(Some(token));
                }

                state.waiters += 1;

                if state.requested < state.waiters {
                    state.requested += 1;
                    self.helper.request_token();
                }

                notified.as_mut().enable();
            }

            // Stop counting as a waiter even when the job is cancelled
            let _waiting = Waiting(&self.state);
            notified.await;
        }
    }

    fn token(&self, token: Option<Acquired>) -> JobToken {
        JobToken {
            token,
            state: Arc::clone(&self.state),
            notify: Arc::clone(&self.notify),
        }
    }
}

struct Waiting<'a>(&'a Mutex<State>);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().waiters -= 1;
    }
}

impl Drop for JobToken {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();

        match self.token.take() {
            None => state.implicit_taken = false,
            // Hand it to a waiting job, otherwise back to the jobserver
            Some(token) if state.waiters > 0 => state.tokens.push(token),
            Some(token) => drop(token),
        }

        if state.waiters > 0 {
            self.notify.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_one_job_per_token_plus_the_implicit_one() {
        let client = Client::new(3).unwrap();
        let tokens = Arc::new(JobTokens::new(client.clone()).unwrap());
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let mut jobs = tokio::task::JoinSet::new();

        for _ in 0..20 {
            let (tokens, running, most) = (tokens.clone(), running.clone(), most.clone());

            jobs.spawn(async move {
                let _token = tokens.acquire().await;
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                running.fetch_sub(1, Ordering::SeqCst);
            });
        }

        jobs.join_all().await;

        assert_eq!(most.load(Ordering::SeqCst), 4);
        assert_eq!(client.available().unwrap(), 3);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn waits_for_a_token_another_process_holds() {
        let client = Client::new(1).unwrap();
        let tokens = JobTokens::new(client.clone()).unwrap();
        let outside = client.acquire().unwrap();

        let first = tokens.acquire().await;
        let second = tokio::time::timeout(Duration::from_millis(100), tokens.acquire()).await;
        assert!(second.is_err());

        drop(outside);
        let second = tokio::time::timeout(Duration::from_secs(5), tokens.acquire()).await;
        assert!(second.is_ok());

        drop((first, second));
        assert_eq!(client.available().unwrap(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn gives_back_tokens_nobody_waits_for() {
        let client = Client::new(1).unwrap();
        let tokens = Arc::new(JobTokens::new(client.clone()).unwrap());
        let outside = client.acquire().unwrap();

        // The second job requests a token, then gets the implicit one instead
        let first = tokens.acquire().await;
        let second = tokio::spawn({
            let tokens = Arc::clone(&tokens);
            async move { tokens.acquire().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(first);
        let second = second.await.unwrap();

        // The token it requested arrives later, and nobody needs it
        drop(outside);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(client.available().unwrap(), 1);

        drop(second);
    }
}
