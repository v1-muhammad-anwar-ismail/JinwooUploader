package providers

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const gdriveTokenFileName = "gdrive_token.json"

// getGdriveTokenPath mengembalikan path penyimpanan token di samping executable / cwd
func getGdriveTokenPath() string {
	// Simpan token di direktori yang sama dengan providers.json
	return gdriveTokenFileName
}

func resolveGdriveCredentialsPath(rawPath string) string {
	if _, err := os.Stat(rawPath); err == nil {
		return rawPath
	}
	base := filepath.Base(rawPath)
	candidates := []string{
		filepath.Join("Key Drive API", base),
		filepath.Join("..", "Key Drive API", base),
		filepath.Join("..", "Go_version_1.0", "Key Drive API", base),
		base,
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	return rawPath
}

// getGdriveClient membuat HTTP client yang sudah ter-autentikasi OAuth 2.0
func getGdriveClient(credentialsPath string) (*http.Client, error) {
	resolvedPath := resolveGdriveCredentialsPath(credentialsPath)
	b, err := os.ReadFile(resolvedPath)
	if err != nil {
		return nil, fmt.Errorf("gagal membaca credentials.json di '%s': %w", credentialsPath, err)
	}

	// Parse OAuth 2.0 client config (tipe "Desktop App")
	config, err := google.ConfigFromJSON(b, "https://www.googleapis.com/auth/drive.file")
	if err != nil {
		return nil, fmt.Errorf("gagal mem-parsing credentials.json: %w", err)
	}
	config.RedirectURL = "http://localhost"

	tokenPath := getGdriveTokenPath()

	// Cek apakah token sudah tersimpan & masih valid/bisa di-refresh
	tok, err := loadToken(tokenPath)
	if err == nil {
		ts := config.TokenSource(context.Background(), tok)
		if validTok, tErr := ts.Token(); tErr == nil {
			if validTok.AccessToken != tok.AccessToken {
				saveToken(tokenPath, validTok)
			}
			return config.Client(context.Background(), validTok), nil
		}
		fmt.Println("\n⚠️  Token Google Drive kadaluarsa atau dicabut. Membuka login ulang di browser...")
		_ = os.Remove(tokenPath)
	}

	// Token belum ada atau tidak bisa di-refresh: jalankan flow login via browser
	tok, err = getTokenFromWeb(config)
	if err != nil {
		return nil, err
	}
	saveToken(tokenPath, tok)

	return config.Client(context.Background(), tok), nil
}

// getTokenFromWeb membuka browser untuk login Google dan mendapatkan authorization code
func getTokenFromWeb(config *oauth2.Config) (*oauth2.Token, error) {
	// Gunakan "oob" style (out-of-band) untuk CLI: user copy-paste kode dari browser
	config.RedirectURL = "http://localhost"

	authURL := config.AuthCodeURL(
		"state-token",
		oauth2.AccessTypeOffline,
		oauth2.SetAuthURLParam("prompt", "consent"),
	)

	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════╗")
	fmt.Println("║           LOGIN GOOGLE DRIVE DIPERLUKAN                    ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════╣")
	fmt.Println("║  Browser akan terbuka untuk login ke akun Google Anda.      ║")
	fmt.Println("║  Setelah mengizinkan akses, salin SELURUH URL redirect      ║")
	fmt.Println("║  dari address bar browser (yang dimulai http://localhost...) ║")
	fmt.Println("║  lalu paste di bawah ini.                                   ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════╝")
	fmt.Println()

	// Buka browser otomatis
	openBrowser(authURL)

	fmt.Println("Jika browser tidak terbuka otomatis, buka URL ini secara manual:")
	fmt.Println(authURL)
	fmt.Println()

	fmt.Print("Paste URL redirect dari browser: ")
	reader := bufio.NewReader(os.Stdin)
	redirectURL, _ := reader.ReadString('\n')
	redirectURL = strings.TrimSpace(redirectURL)

	// Ekstrak authorization code dari URL redirect
	// URL formatnya: http://localhost?state=state-token&code=XXXX&scope=...
	code := extractCodeFromURL(redirectURL)
	if code == "" {
		return nil, fmt.Errorf("gagal mengekstrak kode otorisasi dari URL yang Anda tempel")
	}

	tok, err := config.Exchange(context.Background(), code)
	if err != nil {
		return nil, fmt.Errorf("gagal menukar kode otorisasi dengan token: %w", err)
	}

	fmt.Println("✅ Login Google Drive berhasil! Token disimpan untuk sesi berikutnya.")
	return tok, nil
}

// extractCodeFromURL mengambil parameter "code" dari URL redirect (dengan URL-unescape)
func extractCodeFromURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	if !strings.Contains(trimmed, "code=") && !strings.HasPrefix(trimmed, "http") {
		return trimmed
	}
	if parsed, err := url.Parse(trimmed); err == nil {
		if code := parsed.Query().Get("code"); code != "" {
			return code
		}
	}
	idx := strings.Index(trimmed, "code=")
	if idx == -1 {
		return ""
	}
	rest := trimmed[idx+5:]
	if amp := strings.IndexByte(rest, '&'); amp >= 0 {
		rest = rest[:amp]
	}
	if unescaped, err := url.QueryUnescape(rest); err == nil && unescaped != "" {
		return unescaped
	}
	return rest
}

// openBrowser membuka URL di browser default
func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	_ = cmd.Start()
}

// loadToken membaca token yang tersimpan dari file
func loadToken(path string) (*oauth2.Token, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	tok := &oauth2.Token{}
	err = json.NewDecoder(f).Decode(tok)
	return tok, err
}

// saveToken menyimpan token ke file agar bisa digunakan kembali
func saveToken(path string, token *oauth2.Token) {
	// Pastikan direktori ada
	dir := filepath.Dir(path)
	if dir != "." {
		os.MkdirAll(dir, os.ModePerm)
	}

	f, err := os.Create(path)
	if err != nil {
		fmt.Printf("⚠️  Gagal menyimpan token: %v\n", err)
		return
	}
	defer f.Close()
	json.NewEncoder(f).Encode(token)
}
// getOrCreateFolder mencari folder berdasarkan nama, jika tidak ada, ia akan membuat folder tersebut
func getOrCreateFolder(client *http.Client, folderName string) (string, error) {
	query := fmt.Sprintf("name='%s' and mimeType='application/vnd.google-apps.folder' and trashed=false", folderName)
	reqURL := "https://www.googleapis.com/drive/v3/files?q=" + url.QueryEscape(query) + "&fields=files(id,name)"
	
	resp, err := client.Get(reqURL)
	if err != nil {
		return "", fmt.Errorf("gagal melakukan HTTP GET untuk mencari folder: %w", err)
	}
	defer resp.Body.Close()
	
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("Google Drive API menolak pencarian folder (Status %d): %s", resp.StatusCode, string(body))
	}
	
	var searchResult struct {
		Files []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"files"`
	}
	json.Unmarshal(body, &searchResult)
	
	if len(searchResult.Files) > 0 {
		return searchResult.Files[0].ID, nil
	}
	
	// Tidak ketemu, mari buat foldernya
	metadata := map[string]interface{}{
		"name":     folderName,
		"mimeType": "application/vnd.google-apps.folder",
	}
	metadataBytes, _ := json.Marshal(metadata)
	
	reqCreate, err := http.NewRequest("POST", "https://www.googleapis.com/drive/v3/files", bytes.NewBuffer(metadataBytes))
	if err != nil {
		return "", fmt.Errorf("gagal membuat HTTP request pembuatan folder: %w", err)
	}
	reqCreate.Header.Set("Content-Type", "application/json; charset=UTF-8")
	
	respCreate, err := client.Do(reqCreate)
	if err != nil {
		return "", fmt.Errorf("gagal mengeksekusi HTTP request pembuatan folder: %w", err)
	}
	defer respCreate.Body.Close()
	
	createBody, _ := io.ReadAll(respCreate.Body)
	if respCreate.StatusCode != 200 {
		return "", fmt.Errorf("Google Drive API menolak pembuatan folder (Status %d): %s", respCreate.StatusCode, string(createBody))
	}
	
	var createResult struct {
		ID string `json:"id"`
	}
	json.Unmarshal(createBody, &createResult)
	
	if createResult.ID == "" {
		return "", fmt.Errorf("gagal mengekstrak ID folder baru dari response: %s", string(createBody))
	}
	
	return createResult.ID, nil
}

// setFilePublicPermission mengubah hak akses file menjadi "Siapa saja yang memiliki link" sebagai pelihat.
func setFilePublicPermission(client *http.Client, fileID string) error {
	payload := map[string]string{
		"type": "anyone",
		"role": "reader",
	}
	payloadBytes, _ := json.Marshal(payload)
	
	reqURL := fmt.Sprintf("https://www.googleapis.com/drive/v3/files/%s/permissions", fileID)
	req, err := http.NewRequest("POST", reqURL, bytes.NewBuffer(payloadBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("Google Drive menolak pengubahan permission (Status %d): %s", resp.StatusCode, string(body))
	}
	
	return nil
}
// UploadGoogleDrive menangani pengunggahan ke Google Drive menggunakan OAuth 2.0 + Resumable Upload
func UploadGoogleDrive(credentialsPath string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if credentialsPath == "" {
		return "", fmt.Errorf("API Key untuk GoogleDrive harus berupa path absolut menuju file credentials.json dari Google Cloud Console")
	}

	// 1. Dapatkan HTTP client yang ter-autentikasi
	client, err := getGdriveClient(credentialsPath)
	if err != nil {
		return "", err
	}

	// 2. Dapatkan atau Buat Folder "Anime"
	folderID, err := getOrCreateFolder(client, "Anime")
	if err != nil {
		// Deteksi apakah kegagalan ini disebabkan oleh Token Kadaluarsa / Revoked (401 / invalid_grant)
		if strings.Contains(err.Error(), "invalid_grant") || strings.Contains(err.Error(), "Status 401") {
			tokenPath := getGdriveTokenPath()
			os.Remove(tokenPath)
			return "", fmt.Errorf("token Google Drive Anda (gdrive_token.json) sudah kedaluwarsa atau dicabut. Token lama telah otomatis dihapus. Silakan jalankan ulang untuk login kembali")
		}
		return "", err
	}

	// 3. Inisiasi Resumable Upload untuk mendapatkan Session URI ke dalam Folder "Anime"
	metadata := map[string]interface{}{
		"name": fileName,
		"parents": []string{folderID},
	}
	metadataBytes, _ := json.Marshal(metadata)

	reqInit, err := http.NewRequest("POST", "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable", bytes.NewBuffer(metadataBytes))
	if err != nil {
		return "", fmt.Errorf("gagal membuat request inisiasi: %w", err)
	}
	reqInit.Header.Set("Content-Type", "application/json; charset=UTF-8")
	reqInit.Header.Set("X-Upload-Content-Type", "application/octet-stream")
	reqInit.Header.Set("X-Upload-Content-Length", fmt.Sprintf("%d", fileSize))

	respInit, err := client.Do(reqInit)
	if err != nil {
		return "", fmt.Errorf("gagal request inisiasi ke server Google: %w", err)
	}
	defer respInit.Body.Close()

	if respInit.StatusCode != 200 {
		bErr, _ := io.ReadAll(respInit.Body)
		return "", fmt.Errorf("Google menolak inisiasi (Status %d): %s", respInit.StatusCode, string(bErr))
	}

	sessionURI := respInit.Header.Get("Location")
	if sessionURI == "" {
		return "", fmt.Errorf("server Google tidak mengembalikan Session URI (Header Location kosong)")
	}

	// 3. Upload file stream langsung ke Session URI
	reqUpload, err := http.NewRequest("PUT", sessionURI, proxyReader)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload stream: %w", err)
	}
	reqUpload.ContentLength = fileSize
	reqUpload.Header.Set("Content-Type", "application/octet-stream")

	respUpload, err := client.Do(reqUpload)
	if err != nil {
		return "", fmt.Errorf("koneksi stream terputus saat upload ke Google Drive: %w", err)
	}
	defer respUpload.Body.Close()

	bodyBytes, _ := io.ReadAll(respUpload.Body)

	if respUpload.StatusCode != 200 && respUpload.StatusCode != 201 {
		return "", fmt.Errorf("Google menolak file stream (Status %d): %s", respUpload.StatusCode, string(bodyBytes))
	}

	// 4. Parse ID file yang baru ter-upload
	var result map[string]interface{}
	if err := json.Unmarshal(bodyBytes, &result); err != nil {
		return "", fmt.Errorf("berhasil upload tapi gagal memecah respon ID: %s", string(bodyBytes))
	}

	fileID, ok := result["id"].(string)
	if !ok {
		return "Berhasil di-upload ke Google Drive (ID tersembunyi)", nil
	}

	// 6. Ubah permission file agar publik
	err = setFilePublicPermission(client, fileID)
	if err != nil {
		fmt.Printf("\n⚠️ Peringatan: File berhasil diupload, namun gagal mengubah privasi publik: %v\n", err)
	}

	return fmt.Sprintf("https://drive.google.com/file/d/%s/view", fileID), nil
}
