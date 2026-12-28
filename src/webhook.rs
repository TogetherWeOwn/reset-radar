use crate::{
    https,
    store::{Delivery, MAX_ATTEMPTS, Outcome},
};
use hmac::{Hmac, Mac};
use sha2::Sha256;

pub struct Webhook {
    pub url: String,
    secret: String,
}

pub struct Signed<'a> {
    pub id: &'a str,
    pub timestamp: String,
    pub signature: String,
    pub body: &'a str,
}

impl Webhook {
    pub fn new(url: String, secret: String) -> Option<Self> {
        (https(&url) && !secret.trim().is_empty()).then_some(Self { url, secret })
    }

    pub fn sign<'a>(&self, job: &'a Delivery, now: i64) -> Signed<'a> {
        let timestamp = now.to_string();
        let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(timestamp.as_bytes());
        mac.update(b".");
        mac.update(job.body.as_bytes());
        let signature = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
        Signed {
            id: &job.event_id,
            timestamp,
            signature,
            body: &job.body,
        }
    }
}

pub fn outcome(job: &Delivery, status: u16, now: i64, retry_at: i64) -> Outcome {
    match status {
        200..=299 => Outcome::Delivered,
        0 | 408 | 425 | 429 | 500..=599 if job.attempts < MAX_ATTEMPTS => {
            let delay = 300 << (job.attempts - 1);
            Outcome::RetryAt(retry_at.max(now + delay))
        }
        _ => Outcome::Failed,
    }
}
