import archiver from "archiver"
import { deleteKeyRecurse, getObject, headBucket, listAllObjects, listBuckets, setAbortMultipartLifecycle, signDownload } from "../s3.js";
import { BaseProvider } from "./BaseProvider.js";
import { S3Client } from "@aws-sdk/client-s3";
import { finished, pipeline } from "stream/promises";
import fs from 'fs/promises'
import _fs from 'fs'
import path from 'path'
import { FileStore } from "@tus/file-store";

export class LocalProvider extends BaseProvider {
  constructor(config) {
    super(config)
    this.client = new S3Client(this.config.s3)

    this.datastore = new FileStore({
      // namingfunction takes care of this
      directory: process.env.NODE_ENV == "development" ? `../_local_dev_local_data/` : "/data/"
    })
    // this.client.config.credentials().then(console.log)
    // listBuckets(this.client).then(console.log)
    // listAllObjects(this.client, "kb-dev-0", "/").then(console.log)
    // console.log(this.config.s3)
    // console.log(this.client)
  }

  async init() {

  }

  getRootKey() {
    return process.env.NODE_ENV == "development" ? `../_local_dev_local_data/` : ``
  }

  translateDatastoreKeyPath = (key) => {
    return this.datastore.directory + key
  }

  async hasBundle(transferId) {
    try {
      const path = this.translateDatastoreKeyPath(this.getBundleKey(transferId))
      const stat = await fs.stat(path);
      return stat.isFile()
    } catch (err) {
      if (err.code === 'ENOENT') return false
      throw err;
    }
  }

  async listFiles(transferId) {
    super.listFiles()

    const dirPath = this.translateDatastoreKeyPath(await this.getTransferFilesBaseKey(transferId))

    const files = await fs.readdir(dirPath, { withFileTypes: true })

    return Promise.all(
      files
        .filter(file => file.isFile())
        .map(async file => {
          const filePath = path.join(dirPath, file.name)
          const stat = await fs.stat(filePath)
          return {
            id: file.name,
            size: stat.size
          }
        })
    )
  }

  async createZipBundle(transferId, filesList) {
    const bundlePath = this.translateDatastoreKeyPath(this.getBundleKey(transferId))
    await fs.mkdir(path.dirname(bundlePath), { recursive: true })

    const fileStream = await fs.open(bundlePath, 'w')

    const writeStream = fileStream.createWriteStream()

    try {
      await this.prepareZipBundleArchive(transferId, filesList, writeStream)
      await finished(writeStream)
    } catch (err) {
      writeStream.destroy(err)
      throw err
    } finally {
      await fileStream.close().catch(() => { })
    }
    return { ok: true }
  }

  async openPreview(key, size) {
    const path = this.translateDatastoreKeyPath(key)
    const stat = await fs.stat(path)
    if (stat.size !== size) throw new Error("Preview size mismatch")
    return _fs.createReadStream(path)
  }

  async prepareBundleSaved(transferId, fileName) {
    const path = this.translateDatastoreKeyPath(this.getBundleKey(transferId))
    const fileStream = await fs.open(path, 'r')
    const stream = fileStream.createReadStream()
    stream.on('close', () => fileStream.close())
    return { stream }
  }

  async prepareZipBundleArchive(transferId, files, stream) {
    const archive = archiver('zip', { forceZip64: true, store: true })
      .on('error', () => { })
      .on("warning", () => { })

    const archiveDone = pipeline(archive, stream)
    let pipelineErr = null
    archiveDone.catch(err => { pipelineErr = err })

    let current = null
    try {
      for (const f of files) {
        if (pipelineErr) throw pipelineErr

        const filePath = this.translateDatastoreKeyPath(await this.getTransferFileKey(transferId, f.id))

        const readStream = _fs.createReadStream(filePath)
        current = readStream
        archive.append(readStream, { name: f.relativePath })
        await Promise.race([finished(readStream), archiveDone])
        current = null
      }
      await Promise.race([archive.finalize(), archiveDone])
      await archiveDone
    } catch (err) {
      // destroy the in-flight file stream so its fd is released
      current?.destroy(err)
      archive.destroy()
      throw err
    }
  }

  async delete(transferId) {
    const dirPath = this.translateDatastoreKeyPath(this.getTransferBaseKey(transferId))
    try {
      const entries = await fs.readdir(dirPath, { withFileTypes: true })
      const forbiddenFiles = entries.filter(entry => {
        if (!entry.isFile()) return false
        const ext = path.extname(entry.name)
        return ext !== '.json' && ext !== ''
      })
      if (forbiddenFiles.length > 0) {
        return { ok: false, error: 'Directory contains forbidden files' }
      }
      await fs.rm(dirPath, { recursive: true, force: true })
      return { ok: true }
    } catch (err) {
      if (err.code === 'ENOENT') return { ok: true }
      throw err
    }
  }
}

