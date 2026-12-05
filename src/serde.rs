use std::fmt::Formatter;
use std::marker::PhantomData;
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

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