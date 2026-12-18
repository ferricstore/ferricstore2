//! Who a request runs as (ADR-038). Every request carries `Authorization:
//! Basic`, an ACL user and its password (ADR-030). The session kept for
//! those credentials is used while the node says it still holds: its user
//! unchanged, not removed and not expired. Otherwise the password thread
//! checks the password, under the attempt limit every transport shares;
//! requests that arrive together with the same credentials share one
//! check and count as one attempt.

#[cfg(test)]
mod tests;

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use wf_application::authorization::Session;
use wf_application::authorization::attempts::Limiter;
use wf_application::commands::flow::NodeService;
use wf_application::commands::queue::ServiceError;

use crate::error::Refusal;

use super::basic;
use super::sessions::{Keep, Refused, Sessions, Tag};

/// The node's users, the sessions kept for them and the sign-in attempts.
pub(crate) struct Gate {
    service: Arc<dyn NodeService>,
    limiter: Limiter,
    sessions: Sessions,
}

/// The server's clock, in milliseconds since the epoch.
fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A sign-in the password thread was asked for. Its answer lands for
/// everyone who joined it, and so does the thread dropping it unanswered:
/// the request that led it may be gone by then.
struct Landing {
    gate: Arc<Gate>,
    tag: Tag,
    peer: IpAddr,
    user: Vec<u8>,
    landed: bool,
}

impl Landing {
    fn land(mut self, checked: Result<Option<Session>, ServiceError>) {
        self.landed = true;
        let outcome = match checked {
            Ok(Some(session)) => {
                self.gate.limiter.success(self.peer, &self.user);
                Ok(session)
            }
            Ok(None) => {
                tracing::debug!(
                    "HTTP sign-in as {:?} from {} failed",
                    String::from_utf8_lossy(&self.user),
                    self.peer
                );
                Err(Refused::Unauthenticated)
            }
            Err(_) => Err(Refused::Unavailable),
        };
        self.gate.sessions.land(&self.tag, &outcome, Instant::now());
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        if !self.landed {
            let outcome = Err(Refused::Unavailable);
            self.gate.sessions.land(&self.tag, &outcome, Instant::now());
        }
    }
}

impl Gate {
    /// A gate before `service`, keeping sessions as `keep` says.
    ///
    /// # Errors
    /// The system gave no random key.
    pub(crate) fn new(
        service: Arc<dyn NodeService>,
        keep: Option<Keep>,
    ) -> Result<Arc<Self>, String> {
        Ok(Arc::new(Self {
            service,
            limiter: Limiter::default(),
            sessions: Sessions::new(keep)?,
        }))
    }

    /// Whether a kept `session` still holds, brought up to date with the
    /// node's users.
    fn holds(&self, session: &mut Session) -> bool {
        let live = session.expires_at_ms().is_none_or(|at| wall_ms() < at);
        live && self.service.current(session)
    }

    /// Leads the sign-in for `tag`: one attempt by `peer` as `user`, then
    /// the password thread's check.
    fn sign_in(self: &Arc<Self>, tag: Tag, peer: IpAddr, user: Vec<u8>, password: Vec<u8>) {
        if let Err(wait) = self.limiter.permit(peer, &user, Instant::now()) {
            tracing::debug!(
                "HTTP sign-in as {:?} from {peer} refused: too many attempts",
                String::from_utf8_lossy(&user)
            );
            let outcome = Err(Refused::RateLimited(wait));
            return self.sessions.land(&tag, &outcome, Instant::now());
        }
        let name = user.clone();
        let landing = Landing {
            gate: Arc::clone(self),
            tag,
            peer,
            user,
            landed: false,
        };
        self.service.authenticate(
            &name,
            password,
            Box::new(move |checked| landing.land(checked)),
        );
    }

    /// The session of the user `authorization` signs in, for a client at
    /// `peer`.
    ///
    /// # Errors
    /// No usable credentials, too many attempts, or a node that cannot
    /// check a password now.
    pub(crate) async fn admit(
        self: &Arc<Self>,
        peer: IpAddr,
        authorization: Option<&[u8]>,
    ) -> Result<Session, Refusal> {
        let Some((user, password)) = authorization.and_then(basic::credentials) else {
            return Err(Refusal::Unauthenticated);
        };
        let tag = self.sessions.tag(&user, &password);
        let kept = self
            .sessions
            .kept(&tag, Instant::now(), |session| self.holds(session));
        if let Some(session) = kept {
            return Ok(session);
        }
        let (outcome, leads) = self.sessions.join(tag);
        if leads {
            self.sign_in(tag, peer, user, password);
        }
        match outcome.await {
            Ok(Ok(session)) => Ok(session),
            Ok(Err(Refused::Unauthenticated)) => Err(Refusal::Unauthenticated),
            Ok(Err(Refused::RateLimited(retry_after_ms))) => {
                Err(Refusal::RateLimited { retry_after_ms })
            }
            Ok(Err(Refused::Unavailable)) | Err(_) => Err(Refusal::AuthenticationUnavailable),
        }
    }
}
