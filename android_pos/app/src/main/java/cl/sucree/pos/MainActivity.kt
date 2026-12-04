package cl.sucree.pos

import android.annotation.SuppressLint
import android.app.Activity
import android.app.AlertDialog
import android.app.DownloadManager
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.ActivityNotFoundException
import android.content.Intent
import android.content.Context
import android.content.res.ColorStateList
import android.graphics.Color
import android.net.ConnectivityManager
import android.net.Network
import android.net.Uri
import android.os.Environment
import android.media.AudioAttributes
import android.media.RingtoneManager
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.provider.Settings
import android.Manifest
import android.content.pm.PackageManager
import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.webkit.CookieManager
import android.webkit.SafeBrowsingResponse
import android.webkit.SslErrorHandler
import android.webkit.WebChromeClient
import android.webkit.ValueCallback
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.webkit.JavascriptInterface
import android.widget.Button
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ProgressBar
import android.widget.TextView
import android.widget.Toast
import org.json.JSONArray
import org.json.JSONObject
import org.json.JSONTokener
import android.net.http.SslError

class MainActivity : Activity() {
    private lateinit var webView: WebView
    private lateinit var loading: ProgressBar
    private lateinit var connectionPanel: LinearLayout
    private lateinit var printButton: Button
    private var fileChooserCallback: ValueCallback<Array<Uri>>? = null
    private var notificationPermissionRequestPending = false
    private var agendaPdfDialog: AlertDialog? = null
    private var agendaPdfProgress: ProgressBar? = null
    private var agendaPdfDownloadId = -1L
    private var trustedPromptShowing = false
    private var manualLogoutPending = false
    private var networkCallbackRegistered = false
    private val uiHandler = Handler(Looper.getMainLooper())
    private val networkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            runOnUiThread {
                val path = Uri.parse(webView.url ?: "").path
                if ((TrustedDeviceManager.hasTrustedDevice(this@MainActivity) || TrustedDeviceManager.hasPendingRevocation(this@MainActivity)) &&
                    (connectionPanel.visibility == View.VISIBLE || path == "/admin/login")
                ) {
                    TrustedDeviceManager.restoreSession(this@MainActivity) { restored ->
                        if (restored) webView.loadUrl(posStartUrl(intent))
                    }
                }
            }
        }
    }
    private val trustedSessionRefresh = object : Runnable {
        override fun run() {
            if (isFinishing || !TrustedDeviceManager.hasTrustedDevice(this@MainActivity)) return
            TrustedDeviceManager.restoreSession(this@MainActivity) { restored ->
                if (restored && Uri.parse(webView.url ?: "").path == "/admin/login") webView.loadUrl(BuildConfig.POS_URL)
            }
            uiHandler.postDelayed(this, 6 * 60 * 60 * 1000L)
        }
    }
    private val printer by lazy { AndroidSystemPrinterGateway(this) }
    private val saleScreenPoll = object : Runnable {
        override fun run() {
            if (!::webView.isInitialized || isFinishing) return
            webView.evaluateJavascript(
                "(() => { const s=document.getElementById('success-screen'); return !!s && !s.hidden && !!document.getElementById('success-title')?.textContent?.match(/#\\s*\\d+/); })()",
            ) { result ->
                printButton.visibility = if (result == "true") View.VISIBLE else View.GONE
                uiHandler.postDelayed(this, 900)
            }
        }
    }
    private val agendaPdfPoll = object : Runnable {
        override fun run() {
            val id = agendaPdfDownloadId
            if (id <= 0L || isFinishing) return
            try {
                val manager = getSystemService(DownloadManager::class.java)
                val cursor = manager.query(DownloadManager.Query().setFilterById(id))
                cursor?.use {
                    if (!it.moveToFirst()) return@use
                    val status = it.getInt(it.getColumnIndexOrThrow(DownloadManager.COLUMN_STATUS))
                    if (status == DownloadManager.STATUS_SUCCESSFUL) {
                        val uri = manager.getUriForDownloadedFile(id)
                        val validPdf = uri?.let { fileUri ->
                            contentResolver.openInputStream(fileUri)?.use { stream ->
                                val header = ByteArray(5)
                                stream.read(header) == header.size && String(header, Charsets.US_ASCII) == "%PDF-"
                            }
                        } == true
                        cerrarProgresoPdfAgenda()
                        Toast.makeText(
                            this@MainActivity,
                            if (validPdf) "PDF listo. Revisa Descargas." else "La respuesta del servidor no es un PDF. Vuelve a iniciar sesión e inténtalo otra vez.",
                            Toast.LENGTH_LONG,
                        ).show()
                        return
                    }
                    if (status == DownloadManager.STATUS_FAILED) {
                        val reason = it.getInt(it.getColumnIndexOrThrow(DownloadManager.COLUMN_REASON))
                        cerrarProgresoPdfAgenda()
                        Toast.makeText(this@MainActivity, "No se pudo descargar el PDF (código $reason).", Toast.LENGTH_LONG).show()
                        return
                    }
                    val soFar = it.getLong(it.getColumnIndexOrThrow(DownloadManager.COLUMN_BYTES_DOWNLOADED_SO_FAR))
                    val total = it.getLong(it.getColumnIndexOrThrow(DownloadManager.COLUMN_TOTAL_SIZE_BYTES))
                    agendaPdfProgress?.let { progress ->
                        if (total > 0L) {
                            progress.isIndeterminate = false
                            progress.progress = ((soFar * 100L) / total).toInt().coerceIn(0, 100)
                        } else {
                            progress.isIndeterminate = true
                        }
                    }
                }
            } catch (_: Exception) {
                cerrarProgresoPdfAgenda()
                Toast.makeText(this@MainActivity, "No se pudo revisar la descarga del PDF.", Toast.LENGTH_LONG).show()
                return
            }
            uiHandler.postDelayed(this, 400)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        OrderAlertReceiver.acknowledge(this, intent.getStringExtra("attention_key"))
        window.statusBarColor = Color.rgb(255, 248, 239)
        window.navigationBarColor = Color.rgb(255, 248, 239)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            window.decorView.systemUiVisibility =
                View.SYSTEM_UI_FLAG_LIGHT_STATUS_BAR or View.SYSTEM_UI_FLAG_LIGHT_NAVIGATION_BAR
        } else {
            window.decorView.systemUiVisibility = View.SYSTEM_UI_FLAG_LIGHT_STATUS_BAR
        }

        buildScreen()
        configureWebView()
        requestNotificationPermissionIfNeeded()
        if (savedInstanceState == null) {
            loadPosWithTrustedSession(posStartUrl(intent))
        } else {
            webView.restoreState(savedInstanceState)
        }
        PosUpdateManager.handleInstallRequest(this, intent)
        if (intent.getBooleanExtra("confirm_trusted_logout", false)) showTrustedLogoutConfirmation()
    }

    private fun buildScreen() {
        val root = FrameLayout(this).apply {
            setBackgroundColor(Color.rgb(251, 245, 237))
        }
        webView = WebView(this).apply {
            setBackgroundColor(Color.rgb(251, 245, 237))
        }
        loading = ProgressBar(this, null, android.R.attr.progressBarStyleHorizontal).apply {
            isIndeterminate = true
            visibility = View.GONE
            progressDrawable?.setTint(Color.rgb(233, 105, 11))
        }
        connectionPanel = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER
            setPadding(dp(28), dp(24), dp(28), dp(24))
            setBackgroundColor(Color.rgb(251, 245, 237))
            visibility = View.GONE
            addView(TextView(this@MainActivity).apply {
                text = "No fue posible conectar con Sucrée"
                textSize = 20f
                setTextColor(Color.rgb(56, 32, 22))
                gravity = Gravity.CENTER
            }, LinearLayout.LayoutParams(-1, -2))
            addView(TextView(this@MainActivity).apply {
                text = "Revisa la conexión a Internet e inténtalo nuevamente."
                textSize = 14f
                setTextColor(Color.rgb(128, 111, 99))
                gravity = Gravity.CENTER
                setPadding(0, dp(10), 0, dp(18))
            }, LinearLayout.LayoutParams(-1, -2))
            addView(Button(this@MainActivity).apply {
                text = "Reintentar"
                setOnClickListener { webView.reload() }
            })
        }
        printButton = Button(this).apply {
            text = "Imprimir comanda"
            setTextColor(Color.WHITE)
            backgroundTintList = ColorStateList.valueOf(Color.rgb(233, 105, 11))
            visibility = View.GONE
            elevation = dp(8).toFloat()
            setOnClickListener { printConfirmedOrder() }
        }

        root.addView(webView, FrameLayout.LayoutParams(-1, -1))
        root.addView(connectionPanel, FrameLayout.LayoutParams(-1, -1))
        root.addView(loading, FrameLayout.LayoutParams(-1, dp(3), Gravity.TOP))
        root.addView(printButton, FrameLayout.LayoutParams(-2, dp(48), Gravity.TOP or Gravity.END).apply {
            setMargins(0, dp(8), dp(10), 0)
        })
        setContentView(root)
    }

    @SuppressLint("SetJavaScriptEnabled")
    private fun configureWebView() {
        CookieManager.getInstance().apply {
            setAcceptCookie(true)
            setAcceptThirdPartyCookies(webView, false)
        }

        webView.settings.apply {
            javaScriptEnabled = true
            domStorageEnabled = true
            cacheMode = WebSettings.LOAD_DEFAULT
            mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            allowFileAccess = false
            // Android's document picker returns content:// URIs used by HTML file inputs.
            allowContentAccess = true
            javaScriptCanOpenWindowsAutomatically = false
            setSupportMultipleWindows(false)
            builtInZoomControls = false
            displayZoomControls = false
            mediaPlaybackRequiresUserGesture = true
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) safeBrowsingEnabled = true
        }
        webView.addJavascriptInterface(PosBridge(), "SucreePosAndroid")
        WebView.setWebContentsDebuggingEnabled(false)
        webView.webChromeClient = object : WebChromeClient() {
            override fun onProgressChanged(view: WebView?, progress: Int) {
                loading.visibility = if (progress in 1..99) View.VISIBLE else View.GONE
            }

            override fun onShowFileChooser(
                webView: WebView?,
                filePathCallback: ValueCallback<Array<Uri>>?,
                fileChooserParams: FileChooserParams?,
            ): Boolean {
                fileChooserCallback?.onReceiveValue(null)
                fileChooserCallback = filePathCallback
                if (filePathCallback == null || !isTrustedUploadPage(webView?.url)) {
                    fileChooserCallback = null
                    filePathCallback?.onReceiveValue(null)
                    return false
                }

                return try {
                    val pickerIntent = fileChooserParams?.createIntent()
                        ?: Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
                            addCategory(Intent.CATEGORY_OPENABLE)
                            type = "*/*"
                        }
                    startActivityForResult(Intent.createChooser(pickerIntent, "Seleccionar archivo"), FILE_CHOOSER_REQUEST)
                    true
                } catch (_: ActivityNotFoundException) {
                    fileChooserCallback?.onReceiveValue(null)
                    fileChooserCallback = null
                    Toast.makeText(this@MainActivity, "No se encontró un selector de archivos en el dispositivo.", Toast.LENGTH_LONG).show()
                    false
                } catch (_: Exception) {
                    fileChooserCallback?.onReceiveValue(null)
                    fileChooserCallback = null
                    Toast.makeText(this@MainActivity, "No se pudo abrir el selector de archivos.", Toast.LENGTH_LONG).show()
                    false
                }
            }
        }
        webView.webViewClient = object : WebViewClient() {
            override fun shouldOverrideUrlLoading(
                view: WebView?,
                request: WebResourceRequest,
            ): Boolean = routeUrl(request.url)

            @Suppress("DEPRECATION")
            override fun shouldOverrideUrlLoading(view: WebView?, url: String?): Boolean {
                val uri = url?.let { Uri.parse(it) } ?: return true
                return routeUrl(uri)
            }

            override fun onPageStarted(view: WebView?, url: String?, favicon: android.graphics.Bitmap?) {
                connectionPanel.visibility = View.GONE
                loading.visibility = View.VISIBLE
            }

            override fun onPageFinished(view: WebView?, url: String?) {
                loading.visibility = View.GONE
                connectionPanel.visibility = View.GONE
                CookieManager.getInstance().flush()
                if (manualLogoutPending && Uri.parse(url ?: "").path == "/admin/login") {
                    manualLogoutPending = false
                    CookieManager.getInstance().removeAllCookies { CookieManager.getInstance().flush() }
                }
                uiHandler.removeCallbacks(saleScreenPoll)
                uiHandler.post(saleScreenPoll)
                maybeOfferTrustedDevice(url)
                if (Uri.parse(url ?: "").path == "/admin/pos/mobile") {
                    val cookie = CookieManager.getInstance().getCookie(BuildConfig.POS_URL).orEmpty()
                    if (cookie.isNotBlank()) OrderAlertReceiver.startMonitoring(this@MainActivity, cookie)
                }
            }

            override fun onReceivedError(
                view: WebView?,
                request: WebResourceRequest?,
                error: WebResourceError?,
            ) {
                if (request?.isForMainFrame == true) {
                    if (manualLogoutPending) {
                        CookieManager.getInstance().removeAllCookies { CookieManager.getInstance().flush() }
                        manualLogoutPending = false
                    }
                    showConnectionError()
                }
            }

            override fun onReceivedSslError(view: WebView?, handler: SslErrorHandler?, error: SslError?) {
                handler?.cancel()
                showConnectionError()
            }

            override fun onSafeBrowsingHit(
                view: WebView?,
                request: WebResourceRequest?,
                threatType: Int,
                callback: SafeBrowsingResponse?,
            ) {
                callback?.backToSafety(true)
            }
        }
    }

    private fun routeUrl(uri: Uri): Boolean {
        if (isTrustedPosUrl(uri) && uri.path == "/admin/logout") {
            manualLogoutPending = true
            TrustedDeviceManager.revoke(this)
            OrderAlertReceiver.stopMonitoring(this)
            return false
        }
        if (isTrustedPosUrl(uri)) return false
        if (uri.scheme.equals("intent", ignoreCase = true)) return launchIntentUrl(uri.toString())
        if (uri.scheme.equals("tel", ignoreCase = true) ||
            uri.scheme.equals("mailto", ignoreCase = true) ||
            isWhatsAppHost(uri.host)
        ) {
            return openExternal(uri)
        }
        return true
    }

    private fun isTrustedPosUrl(uri: Uri): Boolean {
        val validHost = uri.host?.lowercase() in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl")
        return uri.scheme.equals("https", ignoreCase = true) && validHost && (uri.port == -1 || uri.port == 443)
    }

    private fun isWhatsAppHost(host: String?): Boolean =
        host?.lowercase() in setOf("wa.me", "api.whatsapp.com", "web.whatsapp.com", "chat.whatsapp.com")

    private fun launchIntentUrl(value: String): Boolean {
        val intent = try {
            Intent.parseUri(value, Intent.URI_INTENT_SCHEME)
        } catch (_: Exception) {
            return true
        }
        if (intent.`package` !in setOf("com.whatsapp", "com.whatsapp.w4b")) return true
        return try {
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            startActivity(intent)
            true
        } catch (_: ActivityNotFoundException) {
            val fallback = intent.getStringExtra("browser_fallback_url")?.let { Uri.parse(it) }
            if (fallback != null && isWhatsAppHost(fallback.host)) {
                openExternal(fallback)
            } else {
                Toast.makeText(this, "Instala WhatsApp para continuar.", Toast.LENGTH_LONG).show()
            }
            true
        } catch (_: Exception) {
            true
        }
    }

    private fun openExternal(uri: Uri): Boolean {
        return try {
            startActivity(Intent(Intent.ACTION_VIEW, uri))
            true
        } catch (_: ActivityNotFoundException) {
            Toast.makeText(this, "No hay una aplicación disponible para abrir este enlace.", Toast.LENGTH_LONG).show()
            true
        }
    }

    private fun showConnectionError() {
        loading.visibility = View.GONE
        connectionPanel.visibility = View.VISIBLE
    }

    private fun printConfirmedOrder() {
        val extractTicket = """(() => {
            const screen = document.getElementById('success-screen');
            const title = document.getElementById('success-title')?.textContent?.trim() || '';
            const summary = document.getElementById('success-ticket-summary')?.textContent?.trim()
                || document.getElementById('success-summary')?.innerText?.trim() || '';
            const id = title.match(/#\s*(\d+)/)?.[1];
            if (!screen || screen.hidden || !id || !summary) return null;
            return JSON.stringify({ orderId: id, title, summary });
        })()""".trimIndent()
        webView.evaluateJavascript(extractTicket) { encodedResult ->
            val ticketJson = try {
                JSONTokener(encodedResult ?: "null").nextValue() as? String
            } catch (_: Exception) {
                null
            }
            if (ticketJson == null) {
                Toast.makeText(this, "Primero confirma la venta en el sistema.", Toast.LENGTH_LONG).show()
                return@evaluateJavascript
            }
            try {
                val json = JSONObject(ticketJson)
                printer.print(
                    ConfirmedSaleTicket(
                        orderId = json.getString("orderId"),
                        title = json.getString("title"),
                        summary = json.getString("summary"),
                    ),
                ) { status ->
                    Toast.makeText(this, status, Toast.LENGTH_LONG).show()
                }
            } catch (_: Exception) {
                Toast.makeText(this, "No se pudo preparar la comanda de esta venta.", Toast.LENGTH_LONG).show()
            }
        }
    }

    private fun posStartUrl(source: Intent): String = when {
        source.getBooleanExtra("show_orders", false) -> "${BuildConfig.POS_URL}?tab=orders"
        source.getBooleanExtra("show_agenda_quotes", false) -> "${BuildConfig.POS_URL}?tab=tortas"
        source.getBooleanExtra("show_reminders", false) -> "${BuildConfig.POS_URL}?tab=tortas"
        else -> BuildConfig.POS_URL
    }

    private fun createOrderNotificationChannel() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
        val sound = RingtoneManager.getDefaultUri(RingtoneManager.TYPE_NOTIFICATION)
        val audio = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_NOTIFICATION)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build()
        val channel = NotificationChannel(
            ORDER_CHANNEL_ID,
            "Nuevos pedidos Sucrée",
            NotificationManager.IMPORTANCE_HIGH,
        ).apply {
            description = "Avisos cuando ingresa un pedido al POS."
            enableVibration(true)
            setSound(sound, audio)
        }
        getSystemService(NotificationManager::class.java).createNotificationChannel(channel)
    }

    private fun requestNotificationPermissionIfNeeded() {
        if (Build.VERSION.SDK_INT < 33 ||
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED
        ) return
        val prefs = getSharedPreferences("pos_notifications", Context.MODE_PRIVATE)
        if (!prefs.getBoolean("permission_asked", false)) {
            prefs.edit().putBoolean("permission_asked", true).apply()
            notificationPermissionRequestPending = true
            requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), NOTIFICATION_PERMISSION_REQUEST)
        }
    }

    internal fun ensureAgendaReminderNotificationPermission() {
        if (Build.VERSION.SDK_INT < 33 ||
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED ||
            notificationPermissionRequestPending
        ) return

        val prefs = getSharedPreferences("pos_notifications", Context.MODE_PRIVATE)
        if (!prefs.getBoolean("permission_asked", false)) {
            prefs.edit().putBoolean("permission_asked", true).apply()
            notificationPermissionRequestPending = true
            requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), NOTIFICATION_PERMISSION_REQUEST)
            return
        }

        Toast.makeText(this, "Activa las notificaciones de Sucree POS para recibir tus recordatorios.", Toast.LENGTH_LONG).show()
        runCatching {
            startActivity(Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, packageName))
        }
    }

    @Deprecated("Use Activity Result APIs when migrating the legacy permission flow")
    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == NOTIFICATION_PERMISSION_REQUEST) notificationPermissionRequestPending = false
    }

    private fun showNewOrderNotification(orderId: String, customerName: String) {
        OrderAlertReceiver.notifyNew(this, "order", orderId, "Nuevo pedido #$orderId", "${customerName.ifBlank { "Cliente" }} · Requiere atención")
    }

    private inner class PosBridge {
        @JavascriptInterface
        fun getAppVersion(): String = BuildConfig.VERSION_NAME

        @JavascriptInterface
        fun checkForUpdates() {
            PosUpdateManager.check(this@MainActivity, announce = false) { result ->
                runOnUiThread {
                    if (!isFinishing && ::webView.isInitialized) {
                        webView.evaluateJavascript(
                            "window.onSucreePosUpdateCheck && window.onSucreePosUpdateCheck($result)",
                            null,
                        )
                    }
                }
            }
        }

        @JavascriptInterface
        fun downloadAvailableUpdate() {
            val started = PosUpdateManager.downloadAvailableUpdate(this@MainActivity)
            runOnUiThread {
                Toast.makeText(
                    this@MainActivity,
                    if (started) "Descarga iniciada. Al terminar, abre su notificacion para instalarla." else "No hay una nueva version disponible para descargar.",
                    Toast.LENGTH_LONG,
                ).show()
            }
        }

        @JavascriptInterface
        fun startBackgroundAlertMonitoring() {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") || page.path != "/admin/pos/mobile") return@runOnUiThread
                OrderAlertReceiver.startMonitoring(this@MainActivity, CookieManager.getInstance().getCookie(BuildConfig.POS_URL).orEmpty())
            }
        }

        @JavascriptInterface
        fun onNewAgendaQuote(id: String, customer: String, date: String) {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                val safeId = id.filter(Char::isDigit).take(12)
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") || page.path != "/admin/pos/mobile" || safeId.isBlank()) return@runOnUiThread
                OrderAlertReceiver.notifyNew(this@MainActivity, "quote", safeId, "Nueva cotización de torta", "${customer.take(80)} · ${date.take(20)} · Requiere confirmación")
            }
        }

        @JavascriptInterface
        fun syncActiveOrderAlerts(payload: String) = syncAlertIds(payload, "order")

        @JavascriptInterface
        fun syncActiveAgendaQuotes(payload: String) = syncAlertIds(payload, "quote")

        @JavascriptInterface
        fun acknowledgeAttentionAlert(type: String, id: String) {
            val safeId = id.filter(Char::isDigit).take(12)
            OrderAlertReceiver.acknowledge(this@MainActivity, if (type == "order" || type == "quote") "$type:$safeId" else null)
        }

        private fun syncAlertIds(payload: String, type: String) {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") || page.path != "/admin/pos/mobile" || payload.length > 32_000) return@runOnUiThread
                try { OrderAlertReceiver.syncActive(this@MainActivity, type, JSONArray(payload)) } catch (_: Exception) { }
            }
        }

        @JavascriptInterface
        fun syncAgendaReminders(payload: String) {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") ||
                    page.path != "/admin/pos/mobile" || payload.length > 64_000
                ) return@runOnUiThread
                try {
                    AgendaReminderReceiver.syncFromAgenda(this@MainActivity, JSONArray(payload))
                } catch (_: Exception) {
                    Toast.makeText(this@MainActivity, "No se pudieron sincronizar los recordatorios.", Toast.LENGTH_LONG).show()
                }
            }
        }

        @JavascriptInterface
        fun downloadAgendaPdf(orderId: String) {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                val safeId = orderId.filter(Char::isDigit).take(12)
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") ||
                    page.path != "/admin/pos/mobile" || safeId.isBlank()
                ) {
                    Toast.makeText(this@MainActivity, "No se pudo validar la cotizacion.", Toast.LENGTH_LONG).show()
                    return@runOnUiThread
                }
                try {
                    mostrarProgresoPdfAgenda()
                    val uri = Uri.parse("https://pasteleriasucree.cl/api/agenda/evento/$safeId/pdf?download=1")
                    val request = DownloadManager.Request(uri)
                        .setMimeType("application/pdf")
                        .setTitle("Cotizacion de torta #$safeId.pdf")
                        .setDescription("Descargando cotizacion de Sucree POS")
                        .setNotificationVisibility(DownloadManager.Request.VISIBILITY_VISIBLE_NOTIFY_COMPLETED)
                        .setAllowedOverMetered(true)
                        .setDestinationInExternalPublicDir(Environment.DIRECTORY_DOWNLOADS, "cotizacion-torta-$safeId.pdf")
                    CookieManager.getInstance().getCookie(uri.toString())?.let { request.addRequestHeader("Cookie", it) }
                    request.addRequestHeader("User-Agent", WebSettings.getDefaultUserAgent(this@MainActivity))
                    val manager = getSystemService(Context.DOWNLOAD_SERVICE) as DownloadManager
                    agendaPdfDownloadId = manager.enqueue(request)
                    uiHandler.removeCallbacks(agendaPdfPoll)
                    uiHandler.post(agendaPdfPoll)
                } catch (_: Exception) {
                    cerrarProgresoPdfAgenda()
                    Toast.makeText(this@MainActivity, "No se pudo iniciar la descarga del PDF.", Toast.LENGTH_LONG).show()
                }
            }
        }

        @JavascriptInterface
        fun printAgendaTicket(orderId: String, html: String) {
            runOnUiThread {
                val page = Uri.parse(webView.url ?: "")
                val safeId = orderId.filter(Char::isDigit).take(24)
                val validHtml = html.trimStart().startsWith("<!doctype html", ignoreCase = true) &&
                    html.contains("@page { size: 58mm", ignoreCase = true)
                if (page.scheme != "https" || page.host !in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl") ||
                    page.path != "/admin/pos/mobile" || safeId.isBlank() ||
                    html.length > 512_000 || !validHtml
                ) {
                    Toast.makeText(this@MainActivity, "No se pudo validar el ticket de Agenda.", Toast.LENGTH_LONG).show()
                    return@runOnUiThread
                }
                printer.printAgendaTicket(safeId, html) { status ->
                    Toast.makeText(this@MainActivity, status, Toast.LENGTH_LONG).show()
                }
            }
        }

        @JavascriptInterface
        fun printOrder(payload: String) {
            runOnUiThread {
                try {
                    val json = JSONObject(payload)
                    printer.print(
                        ConfirmedSaleTicket(
                            orderId = json.getString("orderId"),
                            title = json.optString("title", "Pedido"),
                            summary = json.optString("summary", ""),
                        ),
                    ) { status -> Toast.makeText(this@MainActivity, status, Toast.LENGTH_LONG).show() }
                } catch (_: Exception) {
                    Toast.makeText(this@MainActivity, "No se pudo preparar el ticket.", Toast.LENGTH_LONG).show()
                }
            }
        }

        @JavascriptInterface
        fun onNewOrder(orderId: String, customerName: String) {
            runOnUiThread { showNewOrderNotification(orderId.take(30), customerName.take(100)) }
        }
    }

    private fun mostrarProgresoPdfAgenda() {
        cerrarProgresoPdfAgenda()
        val content = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(24), dp(12), dp(24), dp(8))
            addView(TextView(this@MainActivity).apply {
                text = "Generando y descargando cotizacion. No cierres Sucree POS."
                textSize = 15f
                setTextColor(Color.rgb(75, 53, 39))
            })
            agendaPdfProgress = ProgressBar(this@MainActivity, null, android.R.attr.progressBarStyleHorizontal).apply {
                max = 100
                isIndeterminate = true
                progressTintList = ColorStateList.valueOf(Color.rgb(233, 105, 11))
                indeterminateTintList = ColorStateList.valueOf(Color.rgb(233, 105, 11))
            }
            addView(agendaPdfProgress, LinearLayout.LayoutParams(-1, dp(8)).apply { topMargin = dp(18) })
        }
        agendaPdfDialog = AlertDialog.Builder(this)
            .setTitle("Preparando cotizacion PDF")
            .setView(content)
            .setCancelable(false)
            .create()
        agendaPdfDialog?.show()
    }

    private fun cerrarProgresoPdfAgenda() {
        uiHandler.removeCallbacks(agendaPdfPoll)
        agendaPdfDownloadId = -1L
        agendaPdfDialog?.dismiss()
        agendaPdfDialog = null
        agendaPdfProgress = null
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        if (PosUpdateManager.handleInstallRequest(this, intent)) return
        if (intent.getBooleanExtra("confirm_trusted_logout", false)) {
            showTrustedLogoutConfirmation()
            return
        }
        OrderAlertReceiver.acknowledge(this, intent.getStringExtra("attention_key"))
        if (intent.getBooleanExtra("show_orders", false) || intent.getBooleanExtra("show_agenda_quotes", false) || intent.getBooleanExtra("show_reminders", false)) {
            webView.loadUrl(posStartUrl(intent))
        }
    }

    @Deprecated("Required by the WebView file chooser callback")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (requestCode == PosUpdateReceiver.INSTALL_PERMISSION_REQUEST) {
            PosUpdateManager.handleInstallPermissionResult(this, requestCode, resultCode)
            return
        }
        if (requestCode != FILE_CHOOSER_REQUEST) return
        val callback = fileChooserCallback ?: return
        fileChooserCallback = null
        val selected = if (resultCode == RESULT_OK) {
            WebChromeClient.FileChooserParams.parseResult(resultCode, data)
                ?.filter { it.scheme == "content" || it.scheme == "file" }
                ?.distinct()
                ?.toTypedArray()
        } else null
        callback.onReceiveValue(selected)
    }

    override fun onSaveInstanceState(outState: Bundle) {
        webView.saveState(outState)
        super.onSaveInstanceState(outState)
    }

    @Deprecated("Use the POS navigation history when available")
    override fun onBackPressed() {
        if (webView.canGoBack()) webView.goBack() else super.onBackPressed()
    }

    override fun onPause() {
        uiHandler.removeCallbacks(saleScreenPoll)
        uiHandler.removeCallbacks(trustedSessionRefresh)
        if (networkCallbackRegistered) {
            runCatching { getSystemService(ConnectivityManager::class.java).unregisterNetworkCallback(networkCallback) }
            networkCallbackRegistered = false
        }
        webView.onPause()
        super.onPause()
    }

    override fun onResume() {
        super.onResume()
        webView.onResume()
        PosUpdateManager.scheduleDaily(this)
        AgendaReminderReceiver.rescheduleSaved(this)
        if (TrustedDeviceManager.hasTrustedDevice(this) || TrustedDeviceManager.hasPendingRevocation(this)) {
            TrustedDeviceManager.restoreSession(this) { restored ->
                if (restored) {
                    OrderAlertReceiver.startMonitoring(this, CookieManager.getInstance().getCookie(BuildConfig.POS_URL).orEmpty())
                    if (Uri.parse(webView.url ?: "").path == "/admin/login") webView.loadUrl(BuildConfig.POS_URL)
                }
            }
            if (TrustedDeviceManager.hasTrustedDevice(this)) {
                uiHandler.removeCallbacks(trustedSessionRefresh)
                uiHandler.postDelayed(trustedSessionRefresh, 6 * 60 * 60 * 1000L)
            }
        }
        if (webView.url != null) uiHandler.post(saleScreenPoll)
        if (!networkCallbackRegistered) {
            runCatching { getSystemService(ConnectivityManager::class.java).registerDefaultNetworkCallback(networkCallback) }
                .onSuccess { networkCallbackRegistered = true }
        }
    }

    override fun onDestroy() {
        fileChooserCallback?.onReceiveValue(null)
        fileChooserCallback = null
        uiHandler.removeCallbacksAndMessages(null)
        agendaPdfDialog?.dismiss()
        agendaPdfDialog = null
        (webView.parent as? ViewGroup)?.removeView(webView)
        webView.stopLoading()
        webView.destroy()
        super.onDestroy()
    }

    private fun dp(value: Int): Int = (value * resources.displayMetrics.density).toInt()

    private fun loadPosWithTrustedSession(targetUrl: String) {
        if (!TrustedDeviceManager.hasTrustedDevice(this)) {
            webView.loadUrl(targetUrl)
            return
        }
        TrustedDeviceManager.restoreSession(this) { webView.loadUrl(targetUrl) }
    }

    private fun maybeOfferTrustedDevice(rawUrl: String?) {
        val uri = rawUrl?.let(Uri::parse) ?: return
        if (!isTrustedPosUrl(uri) || uri.path != "/admin/pos/mobile" ||
            TrustedDeviceManager.hasTrustedDevice(this) || trustedPromptShowing || isFinishing
        ) return
        val cookie = CookieManager.getInstance().getCookie(BuildConfig.POS_URL).orEmpty()
        if (cookie.isBlank()) return
        trustedPromptShowing = true
        AlertDialog.Builder(this)
            .setTitle("Confiar en este dispositivo")
            .setMessage("Sucrée POS podrá mantener la sesión y revisar pedidos cuando vuelva internet. La confianza se guarda sólo en este dispositivo y se revoca al cerrar sesión desde la app.")
            .setNegativeButton("Ahora no", null)
            .setPositiveButton("Confiar") { _, _ ->
                TrustedDeviceManager.enroll(this, cookie, TrustedDeviceManager.deviceLabel()) { success, message ->
                    Toast.makeText(this, message, Toast.LENGTH_LONG).show()
                    if (success) OrderAlertReceiver.startMonitoring(this, CookieManager.getInstance().getCookie(BuildConfig.POS_URL).orEmpty())
                }
            }
            .setOnDismissListener { trustedPromptShowing = false }
            .show()
    }

    private fun showTrustedLogoutConfirmation() {
        AlertDialog.Builder(this)
            .setTitle("Cerrar sesión en este dispositivo")
            .setMessage("Se revocará la confianza de este equipo y se detendrán las notificaciones de Sucrée POS. Para volver a entrar tendrás que iniciar sesión otra vez.")
            .setNegativeButton("Mantener sesión", null)
            .setPositiveButton("Cerrar sesión") { _, _ ->
                manualLogoutPending = true
                TrustedDeviceManager.revoke(this)
                OrderAlertReceiver.stopMonitoring(this)
                webView.loadUrl("https://pasteleriasucree.cl/admin/logout")
            }
            .show()
    }

    private fun isTrustedUploadPage(rawUrl: String?): Boolean {
        val uri = rawUrl?.let(Uri::parse) ?: return false
        return uri.scheme == "https" && uri.host in setOf("pasteleriasucree.cl", "www.pasteleriasucree.cl")
    }

    companion object {
        private const val ORDER_CHANNEL_ID = "sucree_pos_orders_v2"
        private const val NOTIFICATION_PERMISSION_REQUEST = 5102
        private const val FILE_CHOOSER_REQUEST = 5103
    }
}
