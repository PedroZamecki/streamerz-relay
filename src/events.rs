//! The Kick events the relay passes on, and a set of them as bits.
pub const SUPPORTED: [&str; 9] = [
    "channel.followed",
    "livestream.status.updated",
    "livestream.metadata.updated",
    "channel.subscription.new",
    "channel.subscription.renewal",
    "channel.subscription.gifts",
    "moderation.banned",
    "kicks.gifted",
    "chat.message.sent",
];
pub const FOLLOW: u8 = 0;
pub const CHAT: u8 = 8;

pub fn index(name: &str) -> Option<u8> {
    SUPPORTED.iter().position(|n| *n == name).map(|i| i as u8)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mask(pub u16);

impl Mask {
    pub const ALL: Mask = Mask((1 << SUPPORTED.len()) - 1);
    /// Chat is heavy and the desktop already reads it, so it is only sent when asked for.
    pub const DEFAULT: Mask = Mask(Mask::ALL.0 & !(1 << CHAT));
    pub const FOLLOWS: Mask = Mask(1 << FOLLOW);

    pub fn has(self, kind: u8) -> bool {
        self.0 & (1 << kind) != 0
    }

    /// A comma-separated list of names, or None when one is unknown.
    pub fn parse(list: &str) -> Option<Mask> {
        list.split(',')
            .try_fold(Mask(0), |m, name| index(name).map(|i| Mask(m.0 | 1 << i)))
    }

    pub fn names(self) -> impl Iterator<Item = &'static str> {
        SUPPORTED
            .iter()
            .enumerate()
            .filter(move |(i, _)| self.has(*i as u8))
            .map(|(_, n)| *n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_become_masks() {
        assert_eq!(
            Mask::parse("channel.followed,kicks.gifted"),
            Some(Mask(1 | 1 << 7))
        );
        assert_eq!(Mask::parse("nope"), None);
        assert_eq!(Mask::parse(""), None);
        assert!(!Mask::DEFAULT.has(CHAT));
        assert_eq!(Mask::ALL.names().count(), 9);
    }
}
