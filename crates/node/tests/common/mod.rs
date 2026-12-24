//! An exit that keeps what leaves the node.

use crabraft_core::Message;
use crabraft_node::{Answer, Exit, RequestId};

#[derive(Debug, Default)]
pub struct Sink {
    pub sent: Vec<Message>,
    pub answers: Vec<(RequestId, Answer)>,
}

impl Exit for Sink {
    fn send(&mut self, message: Message) {
        self.sent.push(message);
    }

    fn answer(&mut self, request: RequestId, answer: Answer) {
        self.answers.push((request, answer));
    }
}
