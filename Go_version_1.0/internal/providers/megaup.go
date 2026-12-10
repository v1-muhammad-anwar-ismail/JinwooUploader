package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"jinwoo-uploader/internal/core"
)

// UploadMegaUp mengunggah file ke MegaUp menggunakan API YetiShare
func UploadMegaUp(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key (Key 1) untuk MegaUp diwajibkan")
	}

	// Pisahkan key1 dan key2 jika pengguna memasukkan format "key1|key2"
	key1 := apiKey
	key2 := ""
	if parts := strings.SplitN(apiKey, "|", 2); len(parts) == 2 {
		key1 = parts[0]
		key2 = parts[1]
	}

	// 1. Dapatkan Server Upload
	serverURL := fmt.Sprintf("https://megaup.net/api/v2/file/upload?key1=%s&key2=%s", key1, key2)
	reqServer, err := http.NewRequest("GET", serverURL, nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request server: %w", err)
	}
	reqServer.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

	client := &http.Client{}
	respServer, err := client.Do(reqServer)
	if err != nil {
		return "", fmt.Errorf("gagal menghubungi MegaUp API: %w", err)
	}
	defer respServer.Body.Close()

	bodyBytes, _ := io.ReadAll(respServer.Body)

	// Coba parse sebagai JSON yang berisi upload_url
	var serverResult struct {
		Status     string `json:"_status"`
		StatusText string `json:"_statusText"`
		Result     string `json:"result_url"`
		UploadURL  string `json:"upload_url"`
		FileURL    string `json:"file_url"`
		URL        string `json:"url"`
		ShortURL   string `json:"short_url"`
	}

	if err := json.Unmarshal(bodyBytes, &serverResult); err != nil {
		return "", fmt.Errorf("gagal parsing respons MegaUp (raw: %s): %w", string(bodyBytes), err)
	}

	// Cek apakah sudah langsung mengembalikan URL file (one-step API)
	if serverResult.FileURL != "" {
		return serverResult.FileURL, nil
	}
	if serverResult.URL != "" {
		return serverResult.URL, nil
	}
	if serverResult.ShortURL != "" {
		return serverResult.ShortURL, nil
	}

	// Jika API ini hanya mengembalikan upload_url untuk multipart, kita upload ke sana
	uploadURL := serverResult.UploadURL
	if uploadURL == "" {
		uploadURL = serverResult.Result
	}
	if uploadURL == "" {
		// Coba endpoint alternatif: langsung upload multipart
		uploadURL = fmt.Sprintf("https://megaup.net/api/v2/file/upload?key1=%s&key2=%s", key1, key2)
	}

	// 2. Upload file
	params := map[string]string{
		"key1": key1,
		"key2": key2,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "upload_file", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload: %w", err)
	}

	if serverResult.Result == "" && serverResult.UploadURL == "" && serverResult.FileURL == "" && serverResult.URL == "" && serverResult.ShortURL == "" {
		// Just log the original error from getting the server if we had to fallback to default URL
		fmt.Printf("MegaUp: Using fallback URL. Server response was: %s\n", string(bodyBytes))
	}

	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength
	reqUpload.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

	clientUpload := &http.Client{Timeout: 0}
	respUpload, err := clientUpload.Do(reqUpload)
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("koneksi terputus saat upload: %w", err)
	}
	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}
	defer respUpload.Body.Close()

	uploadBody, _ := io.ReadAll(respUpload.Body)

	if respUpload.StatusCode != http.StatusOK && respUpload.StatusCode != 201 {
		return "", fmt.Errorf("server merespon dengan status %d: %s", respUpload.StatusCode, string(uploadBody))
	}

	// Parse respons upload
	var uploadResult struct {
		Status string `json:"_status"`
		URL    string `json:"url"`
		Data   []struct {
			URL      string `json:"url"`
			ShortURL string `json:"short_url"`
		} `json:"data"`
	}

	if err := json.Unmarshal(uploadBody, &uploadResult); err != nil {
		return "", fmt.Errorf("gagal parsing respons upload MegaUp (raw: %s): %w", string(uploadBody), err)
	}

	if uploadResult.URL != "" {
		return uploadResult.URL, nil
	}
	if len(uploadResult.Data) > 0 {
		if uploadResult.Data[0].ShortURL != "" {
			return uploadResult.Data[0].ShortURL, nil
		}
		return uploadResult.Data[0].URL, nil
	}

	return "", fmt.Errorf("upload berhasil tapi tidak mendapatkan URL file (raw: %s)", string(uploadBody))
}
