use std::fmt::{Display, Formatter};
use std::marker::PhantomData;
use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
#[cfg(feature = "proxies")]
use crate::proxies::{Proxy, ProxyError};

/// Fetch first element in an array and discard remainder when deserialising.
pub fn first_element<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>
{
    struct FirstElementVisitor<T> {
        _data: PhantomData<T>
    }
    impl<'de, T: Deserialize<'de>> Visitor<'de> for FirstElementVisitor<T> {
        type Value = Option<T>;

        fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
            formatter.write_str("Expecting a vector of elements")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let first = seq.next_element()?;
            while let Some(_) = seq.next_element::<T>()? {}
            Ok(first)
        }
    }

    deserializer.deserialize_seq(FirstElementVisitor { _data: Default::default() })
}

#[cfg(feature = "proxies")]
impl<'de> Deserialize<'de> for Proxy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>
    {
        struct ProxyVisitor;
        impl<'de> Visitor<'de> for ProxyVisitor {
            type Value = Proxy;

            fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                formatter.write_str("expected string with proxy formatting")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: Error,
            {
                Proxy::parse_line(v).map_err(|err| E::custom(err))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: Error,
            {
                self.visit_str(&v)
            }
        }

        deserializer.deserialize_str(ProxyVisitor)
    }
}

#[cfg(feature = "proxies")]
impl Serialize for Proxy {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer
    {
        let data = self.to_string();
        serializer.serialize_str(&data)
    }
}

#[cfg(feature = "proxies")]
impl serde::de::Error for ProxyError {
    fn custom<T>(msg: T) -> Self
    where
        T: Display
    {
        let msg = msg.to_string();
        ProxyError::ProxyConversionError(msg.into())
    }
}

#[cfg(test)]
mod test {
    use serde::Deserialize;
    use serde_json::json;
    use super::first_element;
    #[derive(Deserialize, Debug, PartialEq, Eq)]
    struct Data {
        #[serde(deserialize_with = "first_element")]
        data: Option<u64>,
    }

    #[test]
    fn get_first_element() {
        let json = json!({
            "data": [1, 2, 3, 4, 5]
        });

        let serialised = serde_json::to_string(&json).expect("Should be valid JSON");

        match serde_json::from_str::<Data>(&serialised) {
            Ok(data) => {
                assert_eq!(data, Data {
                    data: Some(1),
                })
            },
            Err(err) => panic!("{err}")
        }
    }

    #[test]
    fn no_elements() {
        let json = json!({
            "data": []
        });

        let serialised = serde_json::to_string(&json).expect("Should be valid JSON");

        let data: serde_json::Result<Data> = serde_json::from_str(&serialised);

        match serde_json::from_str::<Data>(&serialised) {
            Ok(data) => {
                assert_eq!(data, Data {
                    data: None,
                })
            },
            Err(err) => panic!("{err}")
        }
    }
}