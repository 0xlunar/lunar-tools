

use log::{error, info};
use serde::de::DeserializeOwned;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::BufReader;
use std::marker::PhantomData;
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

/// Data Updater
///
/// Update data for a RwLock based on changes found when requesting new data
///
/// Supports Local files and Network calls
///
/// **Usage:**
/// ```
/// use lunar_tools::data_updater::{DataUpdater, Network, NetworkMethod};
///
/// // reqwest and wreq are both supported clients
/// let mode = Network::new(wreq::Client::new(), "https://example.com/".to_string(), NetworkMethod::GET);
/// let updater = DataUpdater::new(mode);
///
/// let updater = updater.initialise_data().await?;
///
/// let data = updater.data(); // Types will infer once data is used
/// let handle = updater.start();
///
/// /* Main Process Code here */
///
/// let _ = handle.await;
/// ```
pub struct DataUpdater<Mode: ModeMethods<T>, T: DeserializeOwned + Hash + Send + Sync + 'static, State> {
    mode: Mode,
    check_interval: Duration,
    data: Option<Arc<RwLock<T>>>,
    state: PhantomData<State>,
}

pub struct Uninitialised;
pub struct Initialised;

#[cfg(any(feature = "wreq", feature = "reqwest"))]
/// Network call for DataUpdater
pub struct Network {
    url: String,
    client: Client,
    method: NetworkMethod,
}

/// Local file to read for DataUpdater
pub struct LocalFile(PathBuf);

#[cfg(any(feature = "wreq", feature = "reqwest"))]
/// Network methods for making a Network call
pub enum NetworkMethod {
    GET,
    POST,
    PUT,
    PATCH,
    DELETE,
}

#[async_trait::async_trait]
trait ModeMethods<T>: Send + Sync + 'static {
    async fn try_fetch_data(&self) -> anyhow::Result<T>;
}

impl<Mode: ModeMethods<T>, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T, Uninitialised> {

    /// Create a DataUpdater process
    pub fn new(mode: Mode) -> Self {
        Self {
            mode,
            check_interval: Duration::from_mins(1),
            data: None,
            state: PhantomData
        }
    }
}

#[cfg(any(feature = "wreq", feature = "reqwest"))]
impl Network {
    /// Create a network call
    pub fn new(client: Client, url: String, method: NetworkMethod) -> Self {
        Self {
            url,
            client,
            method,
        }
    }
}

impl LocalFile {
    /// Create a local file
    pub fn new(path: PathBuf) -> Self {
        Self(path)
    }
}

impl<Mode: ModeMethods<T>, T: DeserializeOwned + Hash + Send + Sync + 'static, State> DataUpdater<Mode, T, State> {
    fn hash(data: &T) -> u64 {
        let mut hasher = DefaultHasher::default();
        data.hash(&mut hasher);
        hasher.finish()
    }

    async fn update_data_on_change(&mut self, data: T) {
        match &self.data {
            Some(current) => {
                let existing_hash = {
                    let lock = current.read().await;
                    Self::hash(&lock)
                };

                let new_hash = Self::hash(&data);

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

impl<Mode: ModeMethods<T>, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T, Uninitialised> {

    /// Initialise DataUpdater with base data
    ///
    /// Confirms mode used works, provides guarantee to call unwrap on data
    pub async fn initialise_data(self) -> anyhow::Result<DataUpdater<Mode, T, Initialised>> {
        let data: T = self.mode.try_fetch_data().await?;
        Ok(DataUpdater {
            mode: self.mode,
            check_interval: self.check_interval,
            data: Some(Arc::new(RwLock::new(data))),
            state: PhantomData,
        })
    }
}

impl<Mode: ModeMethods<T>, T: DeserializeOwned + Hash + Send + Sync + 'static> DataUpdater<Mode, T, Initialised> {

    /// Current data provided from mode call
    ///
    /// Recommended to call before starting process, so that data can be shared around.
    pub fn data(&self) -> Arc<RwLock<T>> {
        match &self.data {
            Some(data) => data.clone(),
            None => unreachable!("State is initialised"),
        }
    }

    /// Starts long-lived process
    pub fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut manager = self;
            let mut interval = tokio::time::interval(manager.check_interval);

            loop {
                interval.tick().await;
                let data: T = match manager.mode.try_fetch_data().await {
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
#[async_trait::async_trait]
impl<T: DeserializeOwned> ModeMethods<T> for Network {
    async fn try_fetch_data(&self) -> anyhow::Result<T> {
        let response = self.send_request().await?;

        if !response.status().is_success() {
            return Err(format_err!("Unsuccessful request: {}", response.status()));
        }

        let data = response.bytes().await?;

        serde_json::from_slice(&data).map_err(|err| err.into())
    }
}

#[async_trait::async_trait]
impl<T: DeserializeOwned> ModeMethods<T> for LocalFile {
    async fn try_fetch_data(&self) -> anyhow::Result<T> {
        let file = self.get_file().await?;
        let buf = BufReader::new(file.into_std().await);
        serde_json::from_reader(buf).map_err(|err| err.into())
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
