package com.immichframe.immichframe

import android.content.Context
import android.util.Base64
import android.util.Log
import com.google.gson.Gson
import java.io.File
import java.security.MessageDigest
import java.util.UUID

/**
 * Persistent FIFO ring-buffer cache for offline fallback playback.
 *
 * Images are stored in [Context.getFilesDir]/offline_images so Android does not
 * purge them automatically under cache pressure. Each cached entry consists of:
 * - `<id>.img`  raw decoded image bytes (avoids ~33% Base64 overhead on disk)
 * - `<id>.json` compact metadata (thumbHash, photoDate, imageLocation)
 *
 * Eviction supports limiting by maximum image count, maximum total size in MB, or both.
 * Setting a limit to `0` disables that specific limit.
 */
class OfflineImageCache(context: Context) {

    private val cacheDir = File(context.filesDir, "offline_images").apply { mkdirs() }
    private val settingsFile = File(cacheDir, "server_settings.json")
    private val gson = Gson()
    private val lock = Any()

    @Volatile
    private var lastServedId: String? = null

    private data class CachedMeta(
        val thumbHashImageBase64: String,
        val photoDate: String,
        val imageLocation: String
    )

    private data class CacheEntry(
        val id: String,
        val imgFile: File,
        val metaFile: File,
        val lastModified: Long,
        val sizeBytes: Long
    )

    fun saveImage(
        imageResponse: Helpers.ImageResponse,
        maxImages: Int,
        maxSizeMb: Int
    ) {
        if (maxImages == 0 && maxSizeMb == 0) return

        val rawBytes = try {
            Base64.decode(imageResponse.randomImageBase64, Base64.DEFAULT)
        } catch (e: IllegalArgumentException) {
            Log.w(TAG, "Failed to decode Base64 image for cache: ${e.message}")
            return
        }
        if (rawBytes.isEmpty()) return

        val id = stableId(rawBytes)
        val meta = CachedMeta(
            thumbHashImageBase64 = imageResponse.thumbHashImageBase64,
            photoDate = imageResponse.photoDate,
            imageLocation = imageResponse.imageLocation
        )
        val metaBytes = gson.toJson(meta).toByteArray(Charsets.UTF_8)

        synchronized(lock) {
            try {
                if (!cacheDir.exists()) cacheDir.mkdirs()
                val imgFile = File(cacheDir, "$id.img")
                val metaFile = File(cacheDir, "$id.json")

                if (imgFile.exists() && metaFile.exists()) {
                    // Refresh timestamp so recently fetched images stay longer in the buffer
                    val now = System.currentTimeMillis()
                    imgFile.setLastModified(now)
                    metaFile.setLastModified(now)
                } else {
                    writeAtomically(imgFile, rawBytes)
                    writeAtomically(metaFile, metaBytes)
                }

                enforceLimitsLocked(maxImages, maxSizeMb)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to save image to offline cache: ${e.message}")
            }
        }
    }

    fun getRandomImage(): Helpers.ImageResponse? {
        val entries = synchronized(lock) { listEntriesLocked() }
        if (entries.isEmpty()) return null

        val candidates = if (entries.size > 1 && lastServedId != null) {
            entries.filterNot { it.id == lastServedId }
        } else {
            entries
        }
        val selected = candidates.random()
        lastServedId = selected.id

        return try {
            val rawBytes = selected.imgFile.readBytes()
            val meta = gson.fromJson(selected.metaFile.readText(Charsets.UTF_8), CachedMeta::class.java)
            Helpers.ImageResponse(
                randomImageBase64 = Base64.encodeToString(rawBytes, Base64.NO_WRAP),
                thumbHashImageBase64 = meta?.thumbHashImageBase64.orEmpty(),
                photoDate = meta?.photoDate.orEmpty(),
                imageLocation = meta?.imageLocation.orEmpty()
            )
        } catch (e: Exception) {
            Log.w(TAG, "Failed to read cached image ${selected.id}: ${e.message}")
            synchronized(lock) {
                selected.imgFile.delete()
                selected.metaFile.delete()
            }
            null
        }
    }

    fun saveServerSettings(settings: Helpers.ServerSettings) {
        synchronized(lock) {
            try {
                if (!cacheDir.exists()) cacheDir.mkdirs()
                writeAtomically(settingsFile, gson.toJson(settings).toByteArray(Charsets.UTF_8))
            } catch (e: Exception) {
                Log.w(TAG, "Failed to save server settings: ${e.message}")
            }
        }
    }

    fun loadServerSettings(): Helpers.ServerSettings? {
        synchronized(lock) {
            if (!settingsFile.exists()) return null
            return try {
                gson.fromJson(settingsFile.readText(Charsets.UTF_8), Helpers.ServerSettings::class.java)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to load cached server settings: ${e.message}")
                null
            }
        }
    }

    fun getEntryCount(): Int = synchronized(lock) { listEntriesLocked().size }

    fun getTotalSizeBytes(): Long = synchronized(lock) {
        listEntriesLocked().sumOf { it.sizeBytes }
    }

    fun enforceLimits(maxImages: Int, maxSizeMb: Int) {
        synchronized(lock) { enforceLimitsLocked(maxImages, maxSizeMb) }
    }

    fun clear() {
        synchronized(lock) {
            listEntriesLocked().forEach {
                it.imgFile.delete()
                it.metaFile.delete()
            }
            lastServedId = null
        }
    }

    private fun enforceLimitsLocked(maxImages: Int, maxSizeMb: Int) {
        val entries = listEntriesLocked().sortedBy { it.lastModified }.toMutableList()
        val maxSizeBytes = if (maxSizeMb > 0) maxSizeMb.toLong() * 1024L * 1024L else Long.MAX_VALUE
        var totalSize = entries.sumOf { it.sizeBytes }

        while (entries.isNotEmpty() && (
                (maxImages > 0 && entries.size > maxImages) ||
                    (maxSizeMb > 0 && totalSize > maxSizeBytes)
                )
        ) {
            val oldest = entries.removeAt(0)
            totalSize -= oldest.sizeBytes
            oldest.imgFile.delete()
            oldest.metaFile.delete()
        }
    }

    private fun listEntriesLocked(): List<CacheEntry> {
        val files = cacheDir.listFiles() ?: return emptyList()
        val result = mutableListOf<CacheEntry>()
        for (file in files) {
            if (!file.isFile || !file.name.endsWith(".img")) continue
            val id = file.name.removeSuffix(".img")
            val metaFile = File(cacheDir, "$id.json")
            if (!metaFile.exists()) {
                file.delete()
                continue
            }
            result.add(
                CacheEntry(
                    id = id,
                    imgFile = file,
                    metaFile = metaFile,
                    lastModified = file.lastModified(),
                    sizeBytes = file.length() + metaFile.length()
                )
            )
        }
        return result
    }

    private fun writeAtomically(target: File, data: ByteArray) {
        val tmp = File(target.parentFile, "${target.name}.${UUID.randomUUID()}.tmp")
        tmp.writeBytes(data)
        if (!tmp.renameTo(target)) {
            target.writeBytes(data)
            tmp.delete()
        }
    }

    private fun stableId(bytes: ByteArray): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(bytes)
        return digest.take(8).joinToString("") { "%02x".format(it) }
    }

    companion object {
        private const val TAG = "OfflineImageCache"
        const val DEFAULT_MAX_IMAGES = 200
        const val DEFAULT_MAX_SIZE_MB = 150
    }
}
