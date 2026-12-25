use serde::{Serialize, de::DeserializeOwned};

/// A type that can travel between services.
///
/// [`NAME`](Message::NAME) is the contract: every service that handles the message, in whatever
/// language, must use the same one. For services that talk to MassTransit it is the .NET
/// namespace and type name, separated by a colon.
///
/// ```
/// use packhorse_core::Message;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// #[serde(rename_all = "camelCase")]
/// struct OrderPlaced {
///     order_id: u64,
/// }
///
/// impl Message for OrderPlaced {
///     const NAME: &'static str = "Contracts.Orders:OrderPlaced";
/// }
/// ```
///
/// The name is checked when the program is compiled. It has to be 1 to 200 characters long and
/// may hold ASCII letters, digits and `. : _ -`, because brokers use it as the name of a topic:
///
/// ```compile_fail
/// use packhorse_core::{Message, Outgoing};
///
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct Bad;
/// impl Message for Bad {
///     const NAME: &'static str = "order placed";
/// }
/// let _ = Outgoing::publish(&Bad);
/// ```
pub trait Message: Serialize + DeserializeOwned + Send + 'static {
    /// The name that identifies this type of message on the wire.
    const NAME: &'static str;
}

pub(crate) const fn is_valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 200 {
        return false;
    }
    let mut i = 0;
    while i < bytes.len() {
        if !matches!(bytes[i], b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b':' | b'_' | b'-')
        {
            return false;
        }
        i += 1;
    }
    true
}

/// Stops the build when a message has a name that brokers would refuse.
pub(crate) const fn check_name<M: Message>() {
    const {
        assert!(
            is_valid_name(M::NAME),
            "Message::NAME must be 1 to 200 characters out of a-z A-Z 0-9 . : _ -"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::is_valid_name;

    #[test]
    fn names() {
        for good in [
            "a",
            "Contracts.Orders:OrderPlaced",
            "Contracts:Outer-Inner",
            "orders_v2",
        ] {
            assert!(is_valid_name(good), "{good}");
        }
        for bad in ["", "a b", "box📦", "a/b", "a\n"] {
            assert!(!is_valid_name(bad), "{bad}");
        }
        assert!(is_valid_name(&"x".repeat(200)));
        assert!(!is_valid_name(&"x".repeat(201)));
    }
}
