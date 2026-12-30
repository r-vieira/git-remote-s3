extern crate rusoto_core;
extern crate rusoto_s3;

use rusoto_s3::{
    DeleteObjectOutput, DeleteObjectRequest, GetObjectOutput, GetObjectRequest,
    ListObjectsV2Output, ListObjectsV2Request, PutObjectOutput, PutObjectRequest, S3Client, S3,
};

use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::OnceLock;

use tokio::io::AsyncReadExt;
use tokio::runtime::{Builder, Runtime};

use super::errors::*;

/// Run a future to completion on a shared runtime. The runtime must outlive
/// individual requests, as the http client's pooled connections are tied to it.
fn block_on<F: Future>(f: F) -> F::Output {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("failed to start tokio runtime")
        })
        .block_on(f)
}

#[derive(Debug)]
pub struct Key {
    pub bucket: String,
    pub key: String,
}

pub fn get(s3: &S3Client, o: &Key, f: &Path) -> Result<GetObjectOutput> {
    let req = GetObjectRequest {
        bucket: o.bucket.to_owned(),
        key: o.key.to_owned(),
        ..Default::default()
    };
    let mut result = block_on(s3.get_object(req)).chain_err(|| "couldn't get item")?;
    let body = result.body.take().chain_err(|| "no body")?;
    let mut target = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(f)
        .chain_err(|| "open failed")?;
    block_on(async {
        let mut body = body.into_async_read();
        let mut buf = vec![0; 64 * 1024];
        loop {
            let n = body.read(&mut buf).await?;
            if n == 0 {
                return Ok::<_, std::io::Error>(());
            }
            target.write_all(&buf[..n])?;
        }
    })
    .chain_err(|| "copy failed")?;
    Ok(result)
}

pub fn put(s3: &S3Client, f: &Path, o: &Key) -> Result<PutObjectOutput> {
    let mut f = File::open(f).chain_err(|| "open failed")?;
    let mut contents: Vec<u8> = Vec::new();
    f.read_to_end(&mut contents).chain_err(|| "read failed")?;
    let req = PutObjectRequest {
        bucket: o.bucket.to_owned(),
        key: o.key.to_owned(),
        body: Some(contents.into()),
        ..Default::default()
    };
    block_on(s3.put_object(req)).chain_err(|| "Couldn't PUT object")
}

pub fn del(s3: &S3Client, o: &Key) -> Result<DeleteObjectOutput> {
    let req = DeleteObjectRequest {
        bucket: o.bucket.to_owned(),
        key: o.key.to_owned(),
        ..Default::default()
    };
    block_on(s3.delete_object(req)).chain_err(|| "Couldn't DELETE object")
}

pub fn list(s3: &S3Client, k: &Key) -> Result<ListObjectsV2Output> {
    let list_obj_req = ListObjectsV2Request {
        bucket: k.bucket.to_owned(),
        prefix: Some(k.key.to_owned()),
        ..Default::default()
    };
    block_on(s3.list_objects_v2(list_obj_req)).chain_err(|| "Couldn't list items in bucket")
}
