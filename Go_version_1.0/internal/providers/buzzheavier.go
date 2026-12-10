package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// UploadBuzzheavier menangani pengunggahan ke Buzzheavier menggunakan direct PUT stream
func UploadBuzzheavier(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key (Account ID) untuk Buzzheavier diwajibkan")
	}

	// 1. Ambil root directory ID agar file masuk ke dalam akun pengguna
	reqFS, err := http.NewRequest("GET", "https://buzzheavier.com/api/fs", nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request FS: %w", err)
	}
	reqFS.Header.Set("Authorization", "Bearer "+apiKey)
	
	client := &http.Client{Timeout: 0}
	respFS, err := client.Do(reqFS)
	if err != nil {
		return "", fmt.Errorf("gagal mengambil root directory: %w", err)
	}
	defer respFS.Body.Close()

	fsBody, _ := io.ReadAll(respFS.Body)
	if respFS.StatusCode != 200 {
		return "", fmt.Errorf("Buzzheavier gagal mengambil root directory (Status %d): %s", respFS.StatusCode, string(fsBody))
	}

	var fsResult struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(fsBody, &fsResult); err != nil || fsResult.Data.ID == "" {
		return "", fmt.Errorf("gagal mem-parsing root directory ID dari Buzzheavier: %s", string(fsBody))
	}

	rootID := fsResult.Data.ID

	// 2. Upload file ke dalam directory root
	encodedFileName := url.PathEscape(fileName)
	uploadURL := fmt.Sprintf("https://w.buzzheavier.com/%s/%s", rootID, encodedFileName)

	reqUpload, err := http.NewRequest("PUT", uploadURL, proxyReader)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request PUT stream: %w", err)
	}

	// Buzzheavier menggunakan direct body stream, bukan multipart
	reqUpload.Header.Set("Authorization", "Bearer "+apiKey)
	reqUpload.Header.Set("Expect", "100-continue")
	reqUpload.ContentLength = fileSize

	respUpload, err := client.Do(reqUpload)
	if err != nil {
		return "", fmt.Errorf("koneksi stream terputus saat upload ke Buzzheavier: %w", err)
	}
	defer respUpload.Body.Close()

	bodyBytes, _ := io.ReadAll(respUpload.Body)

	if respUpload.StatusCode < 200 || respUpload.StatusCode >= 300 {
		return "", fmt.Errorf("Buzzheavier menolak file stream (Status %d): %s", respUpload.StatusCode, string(bodyBytes))
	}

	// Coba parsing respons JSON untuk mendapatkan ID file asli
	var result struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(bodyBytes, &result); err == nil && result.Data.ID != "" {
		return fmt.Sprintf("https://ts.buzzheavier.com/d/%s", result.Data.ID), nil
	}

	// Fallback: cek apakah respons mengembalikan Location header (redirect)
	if loc := respUpload.Header.Get("Location"); loc != "" {
		return loc, nil
	}

	// Fallback kedua: coba parse sebagai map generik dan cari key apapun yang berisi ID
	var genericResult map[string]interface{}
	if err := json.Unmarshal(bodyBytes, &genericResult); err == nil {
		// Cari field yang mengandung ID pendek
		for _, key := range []string{"id", "fileId", "file_id", "slug", "hash"} {
			if val, ok := genericResult[key]; ok {
				if strVal, ok := val.(string); ok && strVal != "" {
					return fmt.Sprintf("https://ts.buzzheavier.com/d/%s", strVal), nil
				}
			}
		}
	}

	// Jika semua gagal, kembalikan raw body sebagai catatan
	return fmt.Sprintf("https://buzzheavier.com (Respon: %s)", string(bodyBytes)), nil
}
