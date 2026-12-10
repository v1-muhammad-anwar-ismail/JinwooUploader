package providers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type tusUploadResp struct {
	TusUrl      string `json:"tusUrl"`
	AccessToken string `json:"accessToken"`
}

type videoManageResp struct {
	Data []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"data"`
}

// UploadViaTus adalah fungsi generik untuk menangani protokol TUS 20GB dari (RpmShare, StreamP2P, Player4Me)
func UploadViaTus(baseUrl string, watchUrlFormat string, apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key diwajibkan")
	}

	client := &http.Client{Timeout: 0}

	// 1. Dapatkan endpoint TUS dan Access Token
	reqUpload, err := http.NewRequest("GET", fmt.Sprintf("%s/video/upload", baseUrl), nil)
	if err != nil {
		return "", err
	}
	reqUpload.Header.Set("api-token", apiKey)
	reqUpload.Header.Set("Accept", "application/json")

	respUpload, err := client.Do(reqUpload)
	if err != nil {
		return "", fmt.Errorf("gagal menghubungi /video/upload: %w", err)
	}
	defer respUpload.Body.Close()

	if respUpload.StatusCode != 200 {
		bodyBytes, _ := io.ReadAll(respUpload.Body)
		return "", fmt.Errorf("API mengembalikan status %d: %s", respUpload.StatusCode, string(bodyBytes))
	}

	var uploadData tusUploadResp
	if err := json.NewDecoder(respUpload.Body).Decode(&uploadData); err != nil {
		return "", fmt.Errorf("gagal parsing JSON dari /video/upload: %w", err)
	}

	// 2. Inisiasi TUS Upload (POST)
	reqInit, err := http.NewRequest("POST", uploadData.TusUrl, nil)
	if err != nil {
		return "", err
	}
	
	filenameB64 := base64.StdEncoding.EncodeToString([]byte(fileName))
	tokenB64 := base64.StdEncoding.EncodeToString([]byte(uploadData.AccessToken))
	
	reqInit.Header.Set("Tus-Resumable", "1.0.0")
	reqInit.Header.Set("Upload-Length", fmt.Sprintf("%d", fileSize))
	reqInit.Header.Set("Upload-Metadata", fmt.Sprintf("filename %s, accessToken %s", filenameB64, tokenB64))
	
	respInit, err := client.Do(reqInit)
	if err != nil {
		return "", fmt.Errorf("gagal inisiasi TUS POST: %w", err)
	}
	defer respInit.Body.Close()

	if respInit.StatusCode != 201 {
		return "", fmt.Errorf("TUS server menolak inisiasi (status %d)", respInit.StatusCode)
	}

	locationURI := respInit.Header.Get("Location")
	if locationURI == "" {
		return "", fmt.Errorf("header Location tidak ditemukan pada respon TUS")
	}

	// 3. Patching File Chunks (TUS)
	chunkSize := int64(52428800) // 50MB sesuai dokumentasi
	var offset int64 = 0

	for offset < fileSize {
		remaining := fileSize - offset
		currentChunkSize := chunkSize
		if remaining < chunkSize {
			currentChunkSize = remaining
		}

		limitReader := io.LimitReader(proxyReader, currentChunkSize)

		reqPatch, err := http.NewRequest("PATCH", locationURI, limitReader)
		if err != nil {
			return "", err
		}
		
		reqPatch.Header.Set("Tus-Resumable", "1.0.0")
		reqPatch.Header.Set("Upload-Offset", fmt.Sprintf("%d", offset))
		reqPatch.Header.Set("Content-Type", "application/offset+octet-stream")
		reqPatch.ContentLength = currentChunkSize
		
		respPatch, err := client.Do(reqPatch)
		if err != nil {
			return "", fmt.Errorf("gagal upload chunk di offset %d: %w", offset, err)
		}

		if respPatch.StatusCode != 204 && respPatch.StatusCode != 200 {
			respPatch.Body.Close()
			return "", fmt.Errorf("chunk ditolak (status %d) di offset %d", respPatch.StatusCode, offset)
		}
		
		// Dapatkan offset terbaru dari server
		newOffset := respPatch.Header.Get("Upload-Offset")
		respPatch.Body.Close()
		
		if newOffset == "" {
			// Jika tidak ada header Upload-Offset, asumsikan chunk berhasil penuh
			offset += currentChunkSize
		} else {
			fmt.Sscanf(newOffset, "%d", &offset)
		}
	}

	// Beri waktu server memproses video
	time.Sleep(2 * time.Second)

	// 4. Dapatkan URL Video final dari /video/manage
	reqManage, err := http.NewRequest("GET", fmt.Sprintf("%s/video/manage?perPage=1", baseUrl), nil)
	if err != nil {
		return "Upload berhasil (TUS), namun gagal mengecek ID Video", nil
	}
	reqManage.Header.Set("api-token", apiKey)
	reqManage.Header.Set("Accept", "application/json")

	respManage, err := client.Do(reqManage)
	if err != nil || respManage.StatusCode != 200 {
		return "Upload berhasil (TUS), namun gagal mengambil detail daftar video", nil
	}
	defer respManage.Body.Close()

	var manageData videoManageResp
	if err := json.NewDecoder(respManage.Body).Decode(&manageData); err == nil && len(manageData.Data) > 0 {
		videoID := manageData.Data[0].ID
		return fmt.Sprintf(watchUrlFormat, videoID), nil
	}

	return "Upload TUS selesai", nil
}
