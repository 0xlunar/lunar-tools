use log::{error, info};
use serde::de::DeserializeOwned;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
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
    data: Arc<RwLock<Option<T>>>,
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

pub trait DataUpdaterMethods {
    type Data: Hash;
    fn data(&self) -> Arc<RwLock<Option<Self::Data>>>;
    fn start(self) -> JoinHandle<()>;
}


#[cfg(any(feature = "wreq", feature = "reqwest"))]
impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Network, T> {
    pub fn new(url: String, client: Client, method: NetworkMethod) -> Self {
        Self {
            mode: Network {
                url,
                client,
                method,
            },
            check_interval: Duration::from_mins(1),
            data: Arc::new(RwLock::new(None)),
        }
    }
}
impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<LocalFile, T> {
    pub fn new(path: PathBuf) -> Self {
        Self {
            mode: LocalFile(path),
            check_interval: Duration::from_mins(1),
            data: Arc::new(RwLock::new(None)),
        }
    }
}

impl<Mode, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T> {
    async fn update_data_on_change(&self, data: T) {
        let lock = self.data.read().await;
        match &*lock {
            Some(item) => {
                let mut hasher = DefaultHasher::default();
                item.hash(&mut hasher);
                let existing_hash = hasher.finish();

                let mut hasher = DefaultHasher::default();
                data.hash(&mut hasher);
                let new_hash = hasher.finish();

                if existing_hash != new_hash {
                    drop(lock);
                    let mut lock = self.data.write().await;
                    *lock = Some(data);
                    info!("Task data successfully updated!");
                }
            }
            None => {
                drop(lock);
                let mut lock = self.data.write().await;
                *lock = Some(data);
                info!("Task data successfully added!");
            }
        }
    }
}

#[cfg(any(feature = "wreq", feature = "reqwest"))]
impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdaterMethods
    for DataUpdater<Network, T>
{
    type Data = T;

    fn data(&self) -> Arc<RwLock<Option<Self::Data>>> {
        self.data.clone()
    }

    fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            let manager = self;
            let mut interval = tokio::time::interval(manager.check_interval);

            loop {
                interval.tick().await;
                let response = match manager.mode.send_request().await {
                    Ok(r) => r,
                    Err(err) => {
                        error!("{err}");
                        continue;
                    }
                };

                if !response.status().is_success() {
                    error!("Unsuccessful request: {}", response.status());
                    continue;
                }

                let data = match response.bytes().await {
                    Ok(b) => b,
                    Err(err) => {
                        error!("{err}");
                        continue;
                    }
                };

                let data: Self::Data = match serde_json::from_slice(&data) {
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

impl<T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdaterMethods for DataUpdater<LocalFile, T> {
    type Data = T;

    fn data(&self) -> Arc<RwLock<Option<Self::Data>>> {
        self.data.clone()
    }

    fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            let manager = self;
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
}

impl LocalFile {
    async fn get_file(&self) -> anyhow::Result<File> {
        File::open(self.0.as_path()).await.map_err(|err| err.into())
    }
}
