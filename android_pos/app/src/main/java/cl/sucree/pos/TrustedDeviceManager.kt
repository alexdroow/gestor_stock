package cl.sucree.pos

import android.content.Context
import android.os.Handler
import android.os.Looper
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import android.webkit.CookieManager
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.security.KeyStore
import java.util.UUID
import java.util.concurrent.Executors
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

object TrustedDeviceManager {
    private const val PREFS = "pos_trusted_device"
    private const val TOKEN_KEY = "encrypted_device_token"
    private const val PENDING_REVOKE_KEY = "encrypted_pending_revoke"
    private const val DEVICE_ID_KEY = "device_id"
    private const val LAST_SESSION_REFRESH_KEY = "last_session_refresh"
    private const val LAST_SESSION_ATTEMPT_KEY = "last_session_attempt"
    private const val ORDER_PREFS = "pos_order_alerts"
    private const val ADMIN_COOKIE_KEY = "admin_cookie"
    private const val KEY_ALIAS = "sucree_pos_trusted_device_aes"
    private const val BASE_URL = "https://pasteleriasucree.cl"
    private val executor = Executors.newSingleThreadExecutor()
    private val mainHandler = Handler(Looper.getMainLooper())

    fun hasTrustedDevice(context: Context): Boolean = getToken(context) != null
    fun hasPendingRevocation(context: Context): Boolean = readEncrypted(context, PENDING_REVOKE_KEY) != null
    fun authorizationToken(context: Context): String? = getToken(context)

    fun enroll(context: Context, cookie: String, deviceName: String, onResult: (Boolean, String) -> Unit) {
        executor.execute {
            val payload = JSONObject().apply {
                put("device_id", deviceId(context))
                put("device_name", deviceName.take(80))
            }
            val result = request("/api/pos/trusted-device/register", payload, cookie = cookie)
            val token = result?.first?.optString("device_token")?.takeIf { result.first.optBoolean("success") && it.length >= 40 }
            if (token != null) saveEncrypted(context, TOKEN_KEY, token)
            mainHandler.post {
                onResult(token != null, if (token != null) "Dispositivo de confianza activado." else "No se pudo registrar. Revisa la conexión y que tu sesión siga abierta.")
            }
        }
    }

    fun restoreSession(context: Context, onResult: (Boolean) -> Unit) {
        executor.execute {
            revokePending(context)
            val token = getToken(context)
            val cookie = token?.let { restoreSessionBlocking(context, it) }
            mainHandler.post {
                if (cookie != null) {
                    CookieManager.getInstance().setCookie(BuildConfig.POS_URL, cookie) {
                        CookieManager.getInstance().flush()
                        onResult(true)
                    }
                } else onResult(false)
            }
        }
    }

    fun refreshSessionIfNeeded(context: Context) {
        revokePending(context)
        val prefs = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        val now = System.currentTimeMillis()
        if (now - prefs.getLong(LAST_SESSION_REFRESH_KEY, 0L) < 6 * 60 * 60 * 1000L ||
            now - prefs.getLong(LAST_SESSION_ATTEMPT_KEY, 0L) < 30 * 60 * 1000L
        ) return
        val token = getToken(context) ?: return
        prefs.edit().putLong(LAST_SESSION_ATTEMPT_KEY, now).apply()
        restoreSessionBlocking(context, token)
    }

    fun revoke(context: Context) {
        val token = getToken(context) ?: return
        saveEncrypted(context, PENDING_REVOKE_KEY, token)
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit().remove(TOKEN_KEY).apply()
        context.getSharedPreferences(ORDER_PREFS, Context.MODE_PRIVATE).edit()
            .putBoolean("monitor_enabled", false)
            .remove(ADMIN_COOKIE_KEY)
            .apply()
        executor.execute { revokePending(context) }
    }

    private fun restoreSessionBlocking(context: Context, token: String): String? {
        val result = request("/api/pos/trusted-device/session", JSONObject(), bearer = token, captureCookie = true)
            ?: return null
        if (!result.first.optBoolean("success")) return null
        val cookie = result.second ?: return null
        context.getSharedPreferences(ORDER_PREFS, Context.MODE_PRIVATE).edit().putString(ADMIN_COOKIE_KEY, cookie).apply()
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
            .putLong(LAST_SESSION_REFRESH_KEY, System.currentTimeMillis())
            .apply()
        return cookie
    }

    private fun revokePending(context: Context) {
        val token = readEncrypted(context, PENDING_REVOKE_KEY) ?: return
        val result = request("/api/pos/trusted-device/revoke", JSONObject(), bearer = token)
        if (result?.first?.optBoolean("success") == true) {
            context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit().remove(PENDING_REVOKE_KEY).apply()
        }
    }

    private fun request(
        path: String,
        payload: JSONObject,
        cookie: String? = null,
        bearer: String? = null,
        captureCookie: Boolean = false,
    ): Pair<JSONObject, String?>? {
        var connection: HttpURLConnection? = null
        return try {
            connection = (URL(BASE_URL + path).openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                connectTimeout = 8_000
                readTimeout = 12_000
                useCaches = false
                doOutput = true
                setRequestProperty("Accept", "application/json")
                setRequestProperty("Content-Type", "application/json; charset=utf-8")
                setRequestProperty("User-Agent", "SucreePOS-Android")
                cookie?.takeIf { it.isNotBlank() }?.let { setRequestProperty("Cookie", it) }
                bearer?.takeIf { it.isNotBlank() }?.let { setRequestProperty("Authorization", "Bearer $it") }
            }
            connection.outputStream.use { it.write(payload.toString().toByteArray(Charsets.UTF_8)) }
            val stream = if (connection.responseCode in 200..299) connection.inputStream else connection.errorStream
            val json = stream?.bufferedReader(Charsets.UTF_8)?.use { JSONObject(it.readText()) } ?: JSONObject()
            val sessionCookie = if (captureCookie && connection.responseCode in 200..299) {
                connection.getHeaderField("Set-Cookie")?.substringBefore(';')
            } else null
            json to sessionCookie
        } catch (_: Exception) {
            null
        } finally {
            connection?.disconnect()
        }
    }

    private fun deviceId(context: Context): String {
        val prefs = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        prefs.getString(DEVICE_ID_KEY, null)?.let { return it }
        val value = UUID.randomUUID().toString()
        prefs.edit().putString(DEVICE_ID_KEY, value).apply()
        return value
    }

    fun deviceLabel(): String = "${android.os.Build.MANUFACTURER} ${android.os.Build.MODEL}".trim().take(80).ifBlank { "Sucrée POS Android" }

    private fun getToken(context: Context): String? = readEncrypted(context, TOKEN_KEY)

    private fun saveEncrypted(context: Context, key: String, value: String) {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, secretKey())
        val encrypted = cipher.doFinal(value.toByteArray(Charsets.UTF_8))
        val combined = cipher.iv + encrypted
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
            .putString(key, Base64.encodeToString(combined, Base64.NO_WRAP)).apply()
    }

    private fun readEncrypted(context: Context, key: String): String? {
        return try {
            val encoded = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).getString(key, null) ?: return null
            val combined = Base64.decode(encoded, Base64.NO_WRAP)
            if (combined.size <= 12) return null
            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            cipher.init(Cipher.DECRYPT_MODE, secretKey(), GCMParameterSpec(128, combined.copyOfRange(0, 12)))
            String(cipher.doFinal(combined.copyOfRange(12, combined.size)), Charsets.UTF_8)
        } catch (_: Exception) {
            null
        }
    }

    private fun secretKey(): SecretKey {
        val keyStore = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        (keyStore.getKey(KEY_ALIAS, null) as? SecretKey)?.let { return it }
        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore")
        generator.init(
            KeyGenParameterSpec.Builder(KEY_ALIAS, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setRandomizedEncryptionRequired(true)
                .setKeySize(256)
                .build(),
        )
        return generator.generateKey()
    }
}
