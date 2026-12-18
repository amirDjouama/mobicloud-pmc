package com.mobicloud.domain.usecase.m08_m09_erasure_coding

import android.content.ContentValues
import android.content.Context
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.util.Log
import android.webkit.MimeTypeMap
import com.mobicloud.core.security.FileEnvelopeCipher
import com.mobicloud.core.security.unwrapFileMasterKey
import com.mobicloud.domain.models.CipherScheme
import com.mobicloud.core.security.hkdfSha256
import com.mobicloud.domain.models.DownloadException
import com.mobicloud.domain.models.DownloadedBlock
import com.mobicloud.domain.models.ErasureFragment
import com.mobicloud.domain.models.ErasureParameters
import com.mobicloud.domain.repository.CatalogRepository
import com.mobicloud.domain.repository.SecurityRepository
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.withContext
import java.io.File
import java.io.FileOutputStream
import java.security.GeneralSecurityException
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Story 6.3 — pipeline de déchiffrement, décodage Erasure (si parité présente)
 * et réassemblage streaming d'un fichier reconstitué à partir des K blocs valides
 * remontés par [DownloadFileBlocksUseCase] (Story 6.2).
 *
 * Garanties :
 *  - Aucune donnée partielle visible (écriture dans un fichier `*.tmp` du `cacheDir` puis `renameTo` atomique).
 *  - Détection immédiate de toute corruption (AES-GCM tag, SHA-256 fichier final).
 *  - Aucun dépassement mémoire sur les gros fichiers (chemin streaming sans parité :
 *    écriture bloc par bloc dans `FileOutputStream(append=true)` + SHA-256 incrémental).
 *  - Zéroïsation systématique de la `fileMasterKey` et de chaque `blockKey` après usage.
 *
 * Voir Story 6.3 Dev Notes pour la justification complète des choix architecturaux.
 */
@Singleton
class AssembleDownloadedFileUseCase @Inject constructor(
    @ApplicationContext private val context: Context,
    private val catalogRepository: CatalogRepository,
    private val securityRepository: SecurityRepository,
    private val decodeErasureFragmentsUseCase: DecodeErasureFragmentsUseCase,
    private val envelopeCipher: FileEnvelopeCipher = FileEnvelopeCipher()
) {

    sealed class AssembleResult {
        data class Success(val filePath: String) : AssembleResult()
        data class Failure(val exception: DownloadException) : AssembleResult()
    }

    sealed class AssembleProgress {
        data class Decrypting(val processed: Int, val k: Int) : AssembleProgress()
        data class Finalized(val result: AssembleResult) : AssembleProgress()
    }

    fun invoke(
        fileHash: String,
        blocks: Map<Int, DownloadedBlock>,
        isPreview: Boolean = false
    ): Flow<AssembleProgress> = flow {
        // 1. Récupération du catalogue + métadonnées de chiffrement
        val catalog = catalogRepository.getEntry(fileHash).getOrNull()
        if (catalog == null) {
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MissingMasterKey(fileHash))
            ))
            return@flow
        }
        val wrapped = catalog.wrappedMasterKey
        if (wrapped == null) {
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MissingMasterKey(fileHash))
            ))
            return@flow
        }
        if (catalog.originalFileSize <= 0L) {
            // Sentinelle "legacy" pre-6.3 : pas d'originalFileSize → décodeur EC ne peut
            // pas trimer le padding correctement.
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MasterKeyTransportGap(fileHash))
            ))
            return@flow
        }

        val encIdentity = securityRepository.getEncryptionIdentity().getOrElse { e ->
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MasterKeyUnwrap(e))
            ))
            return@flow
        }

        val fileMasterKey: ByteArray = try {
            unwrapFileMasterKey(wrapped, encIdentity.privateKey, fileHash)
        } catch (e: GeneralSecurityException) {
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MasterKeyUnwrap(e))
            ))
            return@flow
        }

        val params = ErasureParameters(k = catalog.k, n = catalog.n)
        val k = params.k

        // 2. Validation IV-transport (gap acquis 6.2 → résolu 6.3)
        if (blocks.values.any { it.iv.size != 12 || it.iv.all { b -> b == 0.toByte() } }) {
            fileMasterKey.fill(0)
            emit(AssembleProgress.Finalized(
                AssembleResult.Failure(DownloadException.MasterKeyTransportGap(fileHash))
            ))
            return@flow
        }

        // Nom du temp limité à 32 chars du hash (évite collisions inter-téléchargements
        // tout en gardant un nom raisonnable). `delete()` initial pour purger une
        // tentative précédente avortée.
        val tempFile = File(context.cacheDir, "download_${fileHash.take(32)}.tmp")
        runCatching { tempFile.delete() }

        // Les emit() restent HORS du try : un collecteur qui s'arrête au premier Finalized
        // (ex. `.first { it is Finalized }` dans RunExperimentUseCase) annule le producteur
        // avec une AbortFlowException ; si un catch l'attrapait et ré-émettait, Flow lèverait
        // « exception transparency is violated » et un téléchargement réussi passerait pour un échec.
        val processedCounter = AtomicInteger(0)
        val outcome: AssembleResult = try {
            val digest = MessageDigest.getInstance("SHA-256")
            val originalFileSize = catalog.originalFileSize
            val totalWritten: Long
            if (catalog.cipherScheme == CipherScheme.ENCRYPT_THEN_ENCODE) {
                // Chiffrer-puis-encoder : les blocs sont des fragments Reed-Solomon du chiffré.
                // Intégrité par fragment (SHA-256 = blockId), décodage RS sans clé, puis un seul
                // déchiffrement AES-GCM du fichier entier (tag = intégrité globale).
                val plaintext = openEncryptThenEncode(blocks, params, fileHash, catalog.originalFileSize, fileMasterKey)
                processedCounter.set(k)
                withContext(Dispatchers.IO) { tempFile.writeBytes(plaintext) }
                digest.update(plaintext)
                totalWritten = plaintext.size.toLong()
            } else {
                // Ancien format (encoder-puis-chiffrer) : fichiers déjà stockés.
                val hasParity = blocks.values.any { it.isParity }

                // 3. Déchiffrement parallèle (CPU-bound) sur Dispatchers.Default.
                //    Chaque bloc dérive sa propre `blockKey` via HKDF + index ; clé zéroïsée
                //    immédiatement après `Cipher.doFinal` (format encoder-puis-chiffrer, conservé
                //    uniquement pour relire les fichiers stockés avant chiffrer-puis-encoder).
                val decryptedFragments: List<ErasureFragment> = coroutineScope {
                    blocks.values.map { block ->
                        async {
                            val blockKey = hkdfSha256(
                                ikm = fileMasterKey,
                                info = "block_key_${block.fragmentIndex}".toByteArray()
                            )
                            try {
                                val cipher = Cipher.getInstance("AES/GCM/NoPadding").apply {
                                    init(
                                        Cipher.DECRYPT_MODE,
                                        SecretKeySpec(blockKey, "AES"),
                                        GCMParameterSpec(128, block.iv)
                                    )
                                }
                                val plaintext: ByteArray = try {
                                    cipher.doFinal(block.ciphertext)
                                } catch (e: GeneralSecurityException) {
                                    throw DownloadException.CorruptBlock(
                                        "fragmentIndex=${block.fragmentIndex}: ${e.message}"
                                    )
                                }
                                processedCounter.incrementAndGet()
                                ErasureFragment(
                                    index = block.fragmentIndex,
                                    isParity = block.isParity,
                                    data = plaintext,
                                    originalFileSize = catalog.originalFileSize
                                )
                            } finally {
                                blockKey.fill(0)
                            }
                        }
                    }.awaitAll()
                }

                // 4. Branche streaming (chemin AC#6, sans parité) vs décodage EC (avec parité)

                if (!hasParity) {
                    // Chemin streaming : écrire chaque bloc data dans l'ordre d'index croissant.
                    // SHA-256 incrémental (O(1) mémoire) — pas de relecture du fichier final.
                    val ordered = decryptedFragments.sortedBy { it.index }
                    var written = 0L
                    FileOutputStream(tempFile).use { fos ->
                        for (frag in ordered) {
                            val remaining = originalFileSize - written
                            if (remaining <= 0L) break
                            val take = minOf(frag.data.size.toLong(), remaining).toInt()
                            if (take == frag.data.size) {
                                fos.write(frag.data)
                                digest.update(frag.data)
                            } else {
                                // Dernier bloc data partiel — trim au padding pour respecter
                                // originalFileSize. Évite d'écrire les zéros de padding Erasure.
                                fos.write(frag.data, 0, take)
                                digest.update(frag.data, 0, take)
                            }
                            written += take
                        }
                    }
                    totalWritten = written
                } else {
                    // Chemin décodage EC : reconstruction complète en RAM, puis écriture
                    // d'un seul `writeBytes` (le décodeur trime déjà à originalFileSize).
                    val original = decodeErasureFragmentsUseCase
                        .invoke(decryptedFragments, params)
                        .getOrElse { e ->
                            throw DownloadException.CorruptBlock(
                                "erasure decode échoué: ${e.message}"
                            )
                        }
                    withContext(Dispatchers.IO) { tempFile.writeBytes(original) }
                    digest.update(original)
                    totalWritten = original.size.toLong()
                }
            }

            // 5. Vérification finale — SHA-256 du fichier reconstitué doit matcher
            //    le `fileHash` annoncé dans le catalog.
            if (totalWritten != originalFileSize) {
                throw DownloadException.CorruptBlock(
                    "écriture incomplète: $totalWritten/$originalFileSize"
                )
            }
            val computedHash = digest.digest().joinToString("") { "%02x".format(it) }
            if (computedHash != fileHash) {
                throw DownloadException.CorruptFile(fileHash, computedHash)
            }

            // 6. Publication du fichier reconstitué.
            val outputName = if (catalog.originalFileName.isNotEmpty()) catalog.originalFileName
                             else "mobicloud_${fileHash.take(16)}"

            val finalLocation: String
            if (isPreview) {
                // Preview : reste dans le cache privé (ouverture immédiate via FileProvider,
                // aucune visibilité galerie souhaitée). Move atomique + fallback copyTo.
                val finalDir = File(context.cacheDir, "previews").apply { if (!exists()) mkdirs() }
                val finalFile = File(finalDir, outputName)
                withContext(Dispatchers.IO) {
                    if (!tempFile.renameTo(finalFile)) {
                        tempFile.copyTo(finalFile, overwrite = true)
                        tempFile.delete()
                    }
                }
                finalLocation = finalFile.absolutePath
            } else {
                // Téléchargement : publier dans MediaStore (Android 10+) pour que les images/vidéos
                // apparaissent dans la Galerie (Pictures/Movies) et les autres fichiers dans
                // Téléchargements. Sur Android < 10 (pas de scoped storage), fallback dossier privé.
                val mimeType = inferMimeType(outputName)
                val publishedUri: String? =
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                        withContext(Dispatchers.IO) { publishToMediaStore(tempFile, outputName, mimeType) }
                    } else null

                if (publishedUri != null) {
                    runCatching { tempFile.delete() }
                    finalLocation = publishedUri
                } else {
                    // Fallback : dossier privé de l'app (comportement legacy, non visible Galerie).
                    val finalDir = context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS) ?: context.filesDir
                    if (!finalDir.exists()) finalDir.mkdirs()
                    val finalFile = File(finalDir, outputName)
                    withContext(Dispatchers.IO) {
                        if (!tempFile.renameTo(finalFile)) {
                            tempFile.copyTo(finalFile, overwrite = true)
                            tempFile.delete()
                        }
                    }
                    finalLocation = finalFile.absolutePath
                }
            }
            AssembleResult.Success(finalLocation)
        } catch (e: CancellationException) {
            throw e
        } catch (e: DownloadException) {
            runCatching { tempFile.delete() }
            AssembleResult.Failure(e)
        } catch (e: Exception) {
            runCatching { tempFile.delete() }
            AssembleResult.Failure(DownloadException.CorruptBlock("pipeline inattendu: ${e.message}"))
        } finally {
            fileMasterKey.fill(0)
            runCatching { tempFile.delete() }
        }
        if (outcome is AssembleResult.Success) emit(AssembleProgress.Decrypting(processedCounter.get(), k))
        emit(AssembleProgress.Finalized(outcome))
    }.flowOn(Dispatchers.Default)

    /** Déduit le type MIME depuis l'extension du nom de fichier ; octet-stream si inconnu. */
    /**
     * Chiffrer-puis-encoder : vérifie chaque fragment (SHA-256 = blockId), reconstitue le chiffré
     * par Reed-Solomon (sans clé), puis le déchiffre en une fois (le tag GCM couvre tout le fichier).
     */
    private suspend fun openEncryptThenEncode(
        blocks: Map<Int, DownloadedBlock>,
        params: ErasureParameters,
        fileId: String,
        plaintextSize: Long,
        fileMasterKey: ByteArray
    ): ByteArray {
        val valid = blocks.values.filter { sha256Hex(it.ciphertext).equals(it.blockId, ignoreCase = true) }
        if (valid.size < params.k) {
            throw DownloadException.CorruptBlock(
                "${blocks.size - valid.size} fragment(s) altéré(s) : ${valid.size} valides pour k=${params.k}"
            )
        }
        val nonce = valid.first().iv
        if (valid.any { !it.iv.contentEquals(nonce) }) {
            throw DownloadException.CorruptBlock("nonces divergents entre fragments")
        }
        val cipherSize = FileEnvelopeCipher.ciphertextSize(plaintextSize)
        val shards = valid.sortedBy { it.fragmentIndex }.map {
            ErasureFragment(index = it.fragmentIndex, isParity = it.isParity, data = it.ciphertext, originalFileSize = cipherSize)
        }
        val ciphertext = decodeErasureFragmentsUseCase(shards, params).getOrElse { e ->
            throw DownloadException.CorruptBlock("erasure decode échoué: ${e.message}")
        }
        return withContext(Dispatchers.Default) {
            try {
                envelopeCipher.open(ciphertext, nonce, fileMasterKey, fileId, plaintextSize)
            } catch (e: GeneralSecurityException) {
                throw DownloadException.CorruptBlock("tag AES-GCM invalide : ${e.message}")
            }
        }
    }

    private fun sha256Hex(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

    private fun inferMimeType(fileName: String): String {
        val ext = fileName.substringAfterLast('.', "").lowercase()
        return MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
            ?: "application/octet-stream"
    }

    /**
     * Publie [sourceFile] dans MediaStore (Android 10+, scoped storage — aucune permission requise).
     *  - image   → Pictures/MobiCloud  (visible dans la Galerie)
     *  - video   → Movies/MobiCloud    (visible dans la Galerie)
     *  - autre   → Download/MobiCloud  (visible dans l'app Fichiers / Téléchargements)
     * Retourne l'URI content:// résultant (String) ou null en cas d'échec (le caller fait alors
     * un fallback vers le dossier privé).
     */
    @androidx.annotation.RequiresApi(Build.VERSION_CODES.Q)
    private fun publishToMediaStore(sourceFile: File, displayName: String, mimeType: String): String? =
        runCatching {
            val resolver = context.contentResolver
            val collection: Uri
            val relativePath: String
            when {
                mimeType.startsWith("image/") -> {
                    collection = MediaStore.Images.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
                    relativePath = Environment.DIRECTORY_PICTURES + "/MobiCloud"
                }
                mimeType.startsWith("video/") -> {
                    collection = MediaStore.Video.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
                    relativePath = Environment.DIRECTORY_MOVIES + "/MobiCloud"
                }
                else -> {
                    collection = MediaStore.Downloads.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY)
                    relativePath = Environment.DIRECTORY_DOWNLOADS + "/MobiCloud"
                }
            }

            val values = ContentValues().apply {
                put(MediaStore.MediaColumns.DISPLAY_NAME, displayName)
                put(MediaStore.MediaColumns.MIME_TYPE, mimeType)
                put(MediaStore.MediaColumns.RELATIVE_PATH, relativePath)
                // IS_PENDING=1 cache l'entrée des autres apps tant que l'écriture n'est pas finie.
                put(MediaStore.MediaColumns.IS_PENDING, 1)
            }

            val uri = resolver.insert(collection, values) ?: error("MediaStore insert a retourné null")
            resolver.openOutputStream(uri)?.use { out ->
                sourceFile.inputStream().use { it.copyTo(out) }
            } ?: error("openOutputStream a retourné null")

            values.clear()
            values.put(MediaStore.MediaColumns.IS_PENDING, 0)
            resolver.update(uri, values, null, null)

            Log.i("MobiCloud:Save", "Publié dans MediaStore : $relativePath/$displayName → $uri")
            uri.toString()
        }.getOrElse { e ->
            Log.e("MobiCloud:Save", "publishToMediaStore échoué pour $displayName : ${e.message}", e)
            null
        }
}
