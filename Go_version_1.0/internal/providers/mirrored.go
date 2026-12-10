package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"jinwoo-uploader/internal/core"
)

// UploadMirrored mengunggah file ke Mirrored.to menggunakan Official REST API
func UploadMirrored(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key untuk Mirrored.to diwajibkan")
	}

	// 1. Dapatkan info upload (upload_id dan file_upload_url) via POST
	infoURL := "https://www.mirrored.to/api/v1/get_upload_info"
	formData := url.Values{}
	formData.Set("api_key", apiKey)

	reqInfo, err := http.NewRequest("POST", infoURL, strings.NewReader(formData.Encode()))
	if err != nil {
		return "", fmt.Errorf("gagal membuat request get_upload_info: %w", err)
	}
	reqInfo.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	reqInfo.Header.Set("User-Agent", "JinwooUploader/1.0")

	client := &http.Client{}
	respInfo, err := client.Do(reqInfo)
	if err != nil {
		return "", fmt.Errorf("gagal menghubungi Mirrored API: %w", err)
	}
	defer respInfo.Body.Close()

	infoBody, _ := io.ReadAll(respInfo.Body)

	var infoResult struct {
		Status  interface{} `json:"status"`
		Message struct {
			UploadID       string          `json:"upload_id"`
			FileUploadURL  string          `json:"file_upload_url"`
			UserMirrors    [][]interface{} `json:"user_mirrors"`
			DefaultMirrors [][]interface{} `json:"default_mirrors"`
		} `json:"message"`
	}

	if err := json.Unmarshal(infoBody, &infoResult); err != nil {
		var errResult struct {
			Status  interface{} `json:"status"`
			Message string      `json:"message"`
		}
		if err2 := json.Unmarshal(infoBody, &errResult); err2 == nil {
			return "", fmt.Errorf("gagal mendapatkan info upload: %s", errResult.Message)
		}
		return "", fmt.Errorf("gagal parsing respons info (raw: %s): %w", string(infoBody), err)
	}

	statusStr := fmt.Sprintf("%v", infoResult.Status)
	if statusStr != "true" && statusStr != "1" {
		return "", fmt.Errorf("gagal mendapatkan info upload (raw: %s)", string(infoBody))
	}

	uploadURL := infoResult.Message.FileUploadURL
	if !strings.HasPrefix(uploadURL, "http") {
		uploadURL = "https://www.mirrored.to/api/v1/api_file_upload"
	}
	
	uploadID := infoResult.Message.UploadID

	// Ekstrak daftar mirror untuk finish_upload
	var mirrorNames []string
	if len(infoResult.Message.UserMirrors) > 0 {
		for _, m := range infoResult.Message.UserMirrors {
			if len(m) > 0 {
				if name, ok := m[0].(string); ok {
					mirrorNames = append(mirrorNames, name)
				}
			}
		}
	} else if len(infoResult.Message.DefaultMirrors) > 0 {
		for _, m := range infoResult.Message.DefaultMirrors {
			if len(m) > 0 {
				if name, ok := m[0].(string); ok {
					mirrorNames = append(mirrorNames, name)
				}
			}
		}
	}
	if len(mirrorNames) == 0 {
		mirrorNames = []string{"megaupnet"} // Fallback
	}
	mirrorsParam := strings.Join(mirrorNames, ",")

	// 2. Upload file ke URL yang didapatkan
	params := map[string]string{
		"api_key":   apiKey,
		"upload_id": uploadID,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "Filedata", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload: %w", err)
	}

	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength
	reqUpload.Header.Set("User-Agent", "JinwooUploader/1.0")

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
		return "", fmt.Errorf("server merespon upload dengan status %d: %s", respUpload.StatusCode, string(uploadBody))
	}

	var uploadResult struct {
		Status  interface{} `json:"status"`
		Message string      `json:"message"`
	}
	if err := json.Unmarshal(uploadBody, &uploadResult); err != nil {
		return "", fmt.Errorf("gagal parsing respons upload (raw: %s): %w", string(uploadBody), err)
	}
	statusStr = fmt.Sprintf("%v", uploadResult.Status)
	if statusStr != "true" && statusStr != "1" {
		return "", fmt.Errorf("upload ditolak oleh Mirrored: %s (raw: %s)", uploadResult.Message, string(uploadBody))
	}

	// 3. Panggil finish_upload via POST
	finishURL := "https://www.mirrored.to/api/v1/finish_upload"
	finishData := url.Values{}
	finishData.Set("api_key", apiKey)
	finishData.Set("upload_id", uploadID)
	finishData.Set("mirrors", mirrorsParam)

	reqFinish, err := http.NewRequest("POST", finishURL, strings.NewReader(finishData.Encode()))
	if err != nil {
		return "", fmt.Errorf("gagal membuat request finish_upload: %w", err)
	}
	reqFinish.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	reqFinish.Header.Set("User-Agent", "JinwooUploader/1.0")

	respFinish, err := client.Do(reqFinish)
	if err != nil {
		return "", fmt.Errorf("gagal menghubungi finish_upload: %w", err)
	}
	defer respFinish.Body.Close()

	finishBody, _ := io.ReadAll(respFinish.Body)

	var finishResult struct {
		Status  interface{} `json:"status"`
		Message struct {
			FileID  string `json:"file_id"`
			FullURL string `json:"full_url"`
		} `json:"message"`
	}

	if err := json.Unmarshal(finishBody, &finishResult); err != nil {
		var errResult struct {
			Status  interface{} `json:"status"`
			Message string      `json:"message"`
		}
		if err2 := json.Unmarshal(finishBody, &errResult); err2 == nil {
			return "", fmt.Errorf("finish_upload ditolak: %s", errResult.Message)
		}
		return "", fmt.Errorf("gagal parsing respons finish (raw: %s): %w", string(finishBody), err)
	}

	statusStr = fmt.Sprintf("%v", finishResult.Status)
	if statusStr != "true" && statusStr != "1" {
		return "", fmt.Errorf("finish_upload ditolak (raw: %s)", string(finishBody))
	}

	if finishResult.Message.FullURL == "" {
		return fmt.Sprintf("https://mirrored.to/files/%s", finishResult.Message.FileID), nil
	}

	return finishResult.Message.FullURL, nil
}
