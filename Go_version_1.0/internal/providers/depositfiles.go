package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"

	"jinwoo-uploader/internal/core"
)

// UploadDepositFiles menangani pengunggahan ke DepositFiles secara dinamis (Web Scraping + Multipart)
func UploadDepositFiles(sharedKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if sharedKey == "" {
		return "", fmt.Errorf("API Key (sharedkey) untuk DepositFiles diwajibkan")
	}

	// 1. Scraping HTML dari halaman DepositFiles (dengan sharedkey) untuk mendapatkan dfUploadPath
	// Menggunakan URL dengan parameter sharedkey agar mendapat konteks upload akun
	scrapeURL := fmt.Sprintf("https://depositfiles.com/?sharedkey=%s", sharedKey)
	reqScrape, err := http.NewRequest("GET", scrapeURL, nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request scraping: %w", err)
	}
	// Menyamar sebagai browser sungguhan
	reqScrape.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
	reqScrape.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	reqScrape.Header.Set("Accept-Language", "en-US,en;q=0.5")

	client := &http.Client{}
	respScrape, err := client.Do(reqScrape)
	if err != nil {
		return "", fmt.Errorf("gagal mengambil halaman DepositFiles: %w", err)
	}
	defer respScrape.Body.Close()

	htmlBody, err := io.ReadAll(respScrape.Body)
	if err != nil {
		return "", fmt.Errorf("gagal membaca HTML: %w", err)
	}

	htmlStr := string(htmlBody)

	// Regex untuk mencari var dfUploadPath = "https://fileshare2101.depositfiles.com/FS210-1u/?";
	re := regexp.MustCompile(`dfUploadPath\s*=\s*"(https://[^"]+)"`)
	matches := re.FindStringSubmatch(htmlStr)

	var uploadURL string
	if len(matches) >= 2 {
		uploadURL = matches[1]
	} else {
		// Fallback: cari action URL dari form upload lama
		reForm := regexp.MustCompile(`action="(https://fileshare[^"]+)"`)
		formMatches := reForm.FindStringSubmatch(htmlStr)
		if len(formMatches) >= 2 {
			uploadURL = formMatches[1]
		} else {
			// Fallback terakhir
			uploadURL = "https://fileshare2101.depositfiles.com/FS210-1u/?"
		}
	}

	// 2. Upload file menggunakan parameter asli dari inspeksi Network
	params := map[string]string{
		"format":         "html5",
		"member_passkey": sharedKey,
		"fm":             "_root",
		"fmh":            "",
	}

	// Gunakan "files" sesuai name input file
	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "files", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}
	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength
	reqUpload.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
	reqUpload.Header.Set("Referer", "https://depositfiles.com/")
	reqUpload.Header.Set("Origin", "https://depositfiles.com")
	reqUpload.Header.Set("X-Requested-With", "XMLHttpRequest") // Wajib agar tidak merespon iframe HTML error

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

	bFinal, _ := io.ReadAll(respUpload.Body)
	finalStr := string(bFinal)

	if respUpload.StatusCode != 200 && respUpload.StatusCode != 201 {
		return "", fmt.Errorf("server DepositFiles menolak upload (Status %d): %s", respUpload.StatusCode, finalStr)
	}

	// Cek apakah response berupa iframe script upload_success
	// Contoh: parent.upload_success('dj5kjdxl6', 'file.mp4', '12345', '...', '...', '...');
	reSuccess := regexp.MustCompile(`parent\.upload_success\s*\(\s*'([^']+)'`)
	successMatches := reSuccess.FindStringSubmatch(finalStr)
	if len(successMatches) >= 2 {
		return fmt.Sprintf("https://depositfiles.com/files/%s", successMatches[1]), nil
	}

	// Jika ini HTML iframe error "upload_error"
	if strings.Contains(finalStr, "upload_error") {
		// Coba ekstrak pesan error spesifik jika ada: parent.upload_error('pesan_error_disini')
		reErr := regexp.MustCompile(`parent\.upload_error\s*\(\s*'([^']*)'`)
		errMatches := reErr.FindStringSubmatch(finalStr)
		if len(errMatches) >= 2 && errMatches[1] != "" {
			return "", fmt.Errorf("upload ditolak oleh DepositFiles dengan alasan spesifik: %s", errMatches[1])
		}
		return "", fmt.Errorf("upload ditolak (server merespon dengan parent.upload_error()). Respons mentah: %s", strings.TrimSpace(finalStr))
	}

	// Parse response JSON modern HTML5 (format: {"status":"OK","download_url":"http:\/\/..."})
	var result struct {
		Status      string `json:"status"`
		DownloadURL string `json:"download_url"`
	}
	if err := json.Unmarshal(bFinal, &result); err == nil && result.DownloadURL != "" {
		// Convert http to https
		cleanURL := strings.Replace(result.DownloadURL, "http://", "https://", 1)
		return cleanURL, nil
	}

	// Cari "filecode" : "xyz123" atau URL langsung di seluruh respons
	reCode := regexp.MustCompile(`"filecode"\s*:\s*"([a-zA-Z0-9]+)"`)
	codeMatch := reCode.FindStringSubmatch(finalStr)
	if len(codeMatch) >= 2 {
		return fmt.Sprintf("https://depositfiles.com/files/%s", codeMatch[1]), nil
	}

	reDownload := regexp.MustCompile(`https?://(?:www\.)?depositfiles\.com/files/([a-zA-Z0-9]+)`)
	dlMatches := reDownload.FindStringSubmatch(finalStr)
	if len(dlMatches) >= 2 {
		return fmt.Sprintf("https://depositfiles.com/files/%s", dlMatches[1]), nil
	}
	
	// Jika merespon string murni berupa ID acak pendek
	finalStrTrimmed := strings.TrimSpace(finalStr)
	if len(finalStrTrimmed) > 4 && len(finalStrTrimmed) < 15 && regexp.MustCompile(`^[a-zA-Z0-9]+$`).MatchString(finalStrTrimmed) {
		return fmt.Sprintf("https://depositfiles.com/files/%s", finalStrTrimmed), nil
	}

	return "", fmt.Errorf("berhasil upload tapi respons server aneh: %s", finalStrTrimmed)
}
