use log::{error, info};
use serde::de::DeserializeOwned;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use anyhow::format_err;
use tokio::fs::File;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

#[cfg(feature = "wreq")]
use wreq::{Client, Response};
#[cfg(feature = "reqwest")]
use reqwest::{Client, Response};

pub struct DataUpdater<Mode, T: DeserializeOwned + Hash + Send + Sync + 'static> {
    mode: Mode,
    check_interval: Duration,
    data: Option<Arc<RwLock<T>>>,
}

#[cfg(any(feature = "wreq", feature = "reqwest"))]
pub struct Network {
    url: String,
    client: Client,
    method: NetworkMethod,
}

pub struct LocalFile(PathBuf);

#[cfg(any(feature = "wreq", feature = "reqwest"))]
pub enum NetworkMethod {
    GET,
    POST,
    PUT,
    PATCH,
    DELETE,
}

#[async_trait::async_trait]
pub trait DataUpdaterMethods {
    type Data: Hash;
    async fn initialise_data(&mut self) -> anyhow::Result<()>;
    fn data(&self) -> anyhow::Result<Arc<RwLock<Self::Data>>>;
    fn start(self) -> JoinHandle<()>;
}

impl<Mode, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T> {
    pub fn new(mode: Mode) -> Self {
        Self {
            mode,
            check_interval: Duration::from_mins(1),
            data: None,
        }
    }
}

#[cfg(any(feature = "wreq", feature = "reqwest"))]
impl Network {
    pub fn new(client: Client, url: String, method: NetworkMethod) -> Self {
        Self {
            url,
            client,
            method,
        }
    }
}

impl LocalFile {
    pub fn new(path: PathBuf) -> Self {
        Self(path)
    }
}

// #[cfg(any(feature = "wreq", feature = "reqwest"))]
// impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Network, T> {
//     pub fn new(url: String, client: Client, method: NetworkMethod) -> Self {
//         Self {
//             mode: Network {
//                 url,
//                 client,
//                 method,
//             },
//             check_interval: Duration::from_mins(1),
//             data: None,
//         }
//     }
// }
// impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<LocalFile, T> {
//     pub fn new(path: PathBuf) -> Self {
//         Self {
//             mode: LocalFile(path),
//             check_interval: Duration::from_mins(1),
//             data: None,
//         }
//     }
// }

impl<Mode, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T> {
    async fn update_data_on_change(&mut self, data: T) {
        match &self.data {
            Some(current) => {
                let lock = current.read().await;
                let mut hasher = DefaultHasher::default();
                lock.hash(&mut hasher);
                let existing_hash = hasher.finish();
                drop(lock);

                let mut hasher = DefaultHasher::default();
                data.hash(&mut hasher);
                let new_hash = hasher.finish();

                if existing_hash != new_hash {
                    let mut lock = current.write().await;
                    *lock = data;
                    info!("Task data successfully updated!");
                }
            }
            None => {
                self.data = Some(Arc::new(RwLock::new(data)));
                info!("Task data successfully added!");
            }
        }
    }
}

#[cfg(any(feature = "wreq", feature = "reqwest"))]
#[async_trait::async_trait]
impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdaterMethods
    for DataUpdater<Network, T>
{
    type Data = T;

    async fn initialise_data(&mut self) -> anyhow::Result<()> {
        if self.data.is_some() {
            return Err(format_err!("Already initialised, use start() function."))
        }

        let data = self.mode.fetch_data().await?;
        self.data = Some(Arc::new(RwLock::new(data)));
        Ok(())
    }

    fn data(&self) -> anyhow::Result<Arc<RwLock<Self::Data>>> {
        match &self.data {
            Some(data) => Ok(data.clone()),
            None => Err(format_err!("Data not initialised, use initialise_data() function first.")),
        }
    }

    fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut manager = self;
            let mut interval = tokio::time::interval(manager.check_interval);

            loop {
                interval.tick().await;
                let data: Self::Data = match manager.mode.fetch_data().await {
                    Ok(d) => d,
                    Err(err) => {
                        error!("{err}");
                        continue;
                    }
                };

                manager.update_data_on_change(data).await;
            }
        })
    }
}

#[async_trait::async_trait]
impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdaterMethods for DataUpdater<LocalFile, T> {
    type Data = T;

    async fn initialise_data(&mut self) -> anyhow::Result<()> {
        if self.data.is_some() {
            return Err(format_err!("Already initialised, use start() function."))
        }

        let data = self.mode.fetch_data().await?;
        self.data = Some(Arc::new(RwLock::new(data)));
        Ok(())
    }

    fn data(&self) -> anyhow::Result<Arc<RwLock<Self::Data>>> {
        match &self.data {
            Some(data) => Ok(data.clone()),
            None => Err(format_err!("Data not initialised, use initialise_data() function first.")),
        }
    }

    fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut manager = self;
            let mut interval = tokio::time::interval(manager.check_interval);

            loop {
                interval.tick().await;

                let file = match manager.mode.get_file().await {
                    Ok(f) => f,
                    Err(err) => {
                        error!("{err}");
                        continue;
                    }
                };

                let buf = BufReader::new(file.into_std().await);
                let data: Self::Data = match serde_json::from_reader(buf) {
                    Ok(d) => d,
                    Err(err) => {
                        error!("{err}");
                        continue;
                    }
                };

                manager.update_data_on_change(data).await;
            }
        })
    }
}


#[cfg(any(feature = "wreq", feature = "reqwest"))]
impl Network {
    async fn send_request(&self) -> anyhow::Result<Response> {
        match self.method {
            NetworkMethod::GET => self.client.get(&self.url).send().await,
            NetworkMethod::POST => self.client.post(&self.url).send().await,
            NetworkMethod::PUT => self.client.put(&self.url).send().await,
            NetworkMethod::PATCH => self.client.patch(&self.url).send().await,
            NetworkMethod::DELETE => self.client.delete(&self.url).send().await,
        }
        .map_err(|err| err.into())
    }

    async fn fetch_data<T: DeserializeOwned>(&self) -> anyhow::Result<T> {
        let response = self.send_request().await?;

        if !response.status().is_success() {
            return Err(format_err!("Unsuccessful request: {}", response.status()));
        }

        let data = response.bytes().await?;

        serde_json::from_slice(&data).map_err(|err| err.into())
    }
}

impl LocalFile {
    async fn get_file(&self) -> anyhow::Result<File> {
        File::open(self.0.as_path()).await.map_err(|err| err.into())
    }

    async fn fetch_data<T: DeserializeOwned>(&self) -> anyhow::Result<T> {
        let file = self.get_file().await?;
        let buf = BufReader::new(file.into_std().await);
        serde_json::from_reader(buf).map_err(|err| err.into())
    }
}
