//! Who a request runs as (ADR-038). Every request carries `Authorization:
//! Basic`, an ACL user and its password (ADR-030). The session kept for
//! those credentials is used while the node says it still holds: its user
//! unchanged, not removed and not expired. Otherwise the password thread
//! checks the password, under the attempt limit every transport shares
//! (the node's one limiter); requests that arrive together with the same
//! credentials share one check and count as one attempt, and one client
//! address has at most [`MAX_UNDER_WAY`] checks under way.

#[cfg(test)]
mod tests;

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use wf_application::authorization::Session;
use wf_application::authorization::attempts::{Attempt, Limiter};
use wf_application::commands::flow::NodeService;
use wf_application::commands::queue::ServiceError;

use crate::error::Refusal;

use super::basic;
use super::sessions::{Keep, Outcome, Refused, Sessions, Tag};

/// The bytes of a user's name the log shows.
const SHOWN_NAME: usize = 64;

/// The most sign-ins one client address has under way. A check outlasts
/// a client that hangs up, so this is what keeps one client from queueing
/// any number of them; requests with the same credentials share one.
pub(crate) const MAX_UNDER_WAY: usize = 64;
/// The milliseconds after which an address with that many is to come back.
const COME_BACK_MS: u64 = 1_000;

/// The node's users, the sessions kept for them and the sign-in attempts.
pub(crate) struct Gate {
    service: Arc<dyn NodeService>,
    limiter: Arc<Limiter>,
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
/// the request that led it may be gone by then. Either way its address
/// has one sign-in fewer under way.
struct Landing {
    gate: Arc<Gate>,
    tag: Tag,
    peer: IpAddr,
    attempt: Attempt,
    landed: bool,
}

impl Landing {
    fn land(mut self, checked: Result<Option<Session>, ServiceError>) {
        let outcome = match checked {
            Ok(Some(session)) => {
                self.gate.limiter.success(self.attempt);
                Ok(session)
            }
            Ok(None) => Err(Refused::Unauthenticated),
            Err(_) => Err(self.unchecked()),
        };
        self.tell(&outcome);
    }

    /// What a sign-in the node did not check is told. It said nothing
    /// about the password, so it is no attempt.
    fn unchecked(&self) -> Refused {
        self.gate.limiter.undo(self.attempt);
        Refused::Unavailable
    }

    /// Tells everyone who joined the sign-in its `outcome`. Its address's
    /// place is given back first: a client that hears may send its next
    /// sign-in at once.
    fn tell(&mut self, outcome: &Outcome) {
        self.landed = true;
        self.gate.sessions.end(self.peer);
        self.gate.sessions.land(&self.tag, outcome, Instant::now());
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        if !self.landed {
            let outcome = Err(self.unchecked());
            self.tell(&outcome);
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
            limiter: service.attempts().unwrap_or_default(),
            service,
            sessions: Sessions::new(keep)?,
        }))
    }

    /// Whether a kept `session` still holds, brought up to date with the
    /// node's users.
    fn holds(&self, session: &mut Session) -> bool {
        let live = session.expires_at_ms().is_none_or(|at| wall_ms() < at);
        live && self.service.current(session)
    }

    /// Leads the sign-in for `tag`: a place among those `peer` has under
    /// way, one attempt by it as `user`, then the password thread's check.
    /// An address with no place left is told to come back, which is no
    /// attempt.
    fn sign_in(self: &Arc<Self>, tag: Tag, peer: IpAddr, user: &[u8], password: Vec<u8>) {
        let refuse = |wait| {
            let outcome = Err(Refused::RateLimited(wait));
            self.sessions.land(&tag, &outcome, Instant::now());
        };
        if !self.sessions.begin(peer, MAX_UNDER_WAY) {
            return refuse(COME_BACK_MS);
        }
        let attempt = match self.limiter.permit(peer, user, Instant::now()) {
            Ok(attempt) => attempt,
            Err(wait) => {
                self.sessions.end(peer);
                return refuse(wait);
            }
        };
        let landing = Landing {
            gate: Arc::clone(self),
            tag,
            peer,
            attempt,
            landed: false,
        };
        self.service.authenticate(
            user,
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
            self.sign_in(tag, peer, &user, password);
        }
        // What a client sent as its name is shown cut short.
        let name = String::from_utf8_lossy(user.get(..SHOWN_NAME).unwrap_or(&user));
        match outcome.await {
            Ok(Ok(session)) => Ok(session),
            Ok(Err(Refused::Unauthenticated)) => {
                tracing::debug!("HTTP sign-in as {name:?} from {peer} failed");
                Err(Refusal::Unauthenticated)
            }
            Ok(Err(Refused::RateLimited(retry_after_ms))) => {
                tracing::debug!("HTTP sign-in as {name:?} from {peer} refused: too many attempts");
                Err(Refusal::RateLimited { retry_after_ms })
            }
            Ok(Err(Refused::Unavailable)) | Err(_) => Err(Refusal::AuthenticationUnavailable),
        }
    }
}
