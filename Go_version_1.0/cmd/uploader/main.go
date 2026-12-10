package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"jinwoo-uploader/internal/config"
	"jinwoo-uploader/internal/history"
	"jinwoo-uploader/internal/providers"
	"jinwoo-uploader/internal/ui"
	"os/exec"

	"github.com/fatih/color"
	"github.com/cheggaaa/pb/v3"
)

func main() {
	for {
		ui.FixTerminalFlicker()
		choice := ui.ShowMainMenu()

		if choice == "Keluar" {
			fmt.Println(ui.Cyan("\nMenutup terminal JINWOO UPLOADER... Goodbye!"))
			os.Exit(0)
		}

		if choice == "Kelola Provider" {
			ui.ManageProvidersMenu()
			continue
		}

		if choice == "Lihat Histori Upload" {
			ui.ShowUploadHistory()
			continue
		}

		if choice == "Mulai Upload File" {
			filePaths, selectedProviders, postAction, err := ui.GetUploadConfig()
			if err != nil {
				fmt.Println(color.RedString("\nOperasi dibatalkan: %v\n", err))
				continue
			}

			fmt.Printf("\n%s\n", ui.HiCyan(fmt.Sprintf("=== MEMULAI BATCH UPLOAD UNTUK %d FILE ===", len(filePaths))))

			cfgMap, err := config.LoadConfig()
			if err != nil {
				fmt.Println(color.RedString("Gagal memuat konfigurasi API Key: %v\n", err))
				continue
			}

			// Looping per file
			for idx, filePath := range filePaths {
				// Baris kosong untuk memisahkan UI antar file
				fmt.Println() 
				color.HiCyan("---------------------------------------------------------")
				fmt.Printf("Mempersiapkan File %d dari %d...\n", idx+1, len(filePaths))
				color.HiCyan("---------------------------------------------------------")

			// Buka file sementara HANYA untuk mendapatkan ukuran file
			fStat, err := os.Open(filePath)
			if err != nil {
				fmt.Println(color.RedString("\nGagal membaca file lokal: %v\n", err))
				continue
			}
			fileInfo, err := fStat.Stat()
			fStat.Close() // Langsung tutup setelah dapat info

			if err != nil {
				fmt.Println(color.RedString("\nGagal membaca file info: %v\n", err))
				continue
			}
			fileSize := fileInfo.Size()

			// Inisialisasi ProgressBar ganda (Pool) menggunakan pb/v3
			var bars []*pb.ProgressBar
			barMap := make(map[string]*pb.ProgressBar)

			for _, provider := range selectedProviders {
				barName := fmt.Sprintf("[%s]", provider)
				// pb/v3 secara otomatis mengadopsi tampilan [######     ] ala Linux!
				bar := pb.New64(fileSize).
					SetTemplate(pb.Full).
					Set("prefix", ui.Tosca(fmt.Sprintf("%-15s", barName)))
				
				barMap[provider] = bar
				bars = append(bars, bar)
			}

			pool, err := pb.StartPool(bars...)
			if err != nil {
				fmt.Println(color.RedString("Gagal memulai progress bar pool: %v", err))
				continue
			}

			fileName := filepath.Base(filePath)
			fmt.Printf("Membangun koneksi paralel untuk file: %s (%.2f MB)\n\n", ui.Magenta(fileName), float64(fileSize)/(1024*1024))

			var wg sync.WaitGroup
			var results sync.Map

			for _, provider := range selectedProviders {
				wg.Add(1)

				bar := barMap[provider]

				go func(provName string, b *pb.ProgressBar) {
					defer wg.Done()
					defer b.Finish()

					// PERBAIKAN FATAL: Setiap provider HARUS membuka file stream-nya sendiri!
					fProv, err := os.Open(filePath)
					if err != nil {
						results.Store(provName, color.RedString("API Error: gagal membaca file: %v", err))
						// Catat kegagalan ke histori
						history.SaveRecord(history.UploadRecord{
							FileName:     fileName,
							FileSize:     fileSize,
							ProviderName: provName,
							Status:       "gagal",
							ErrorMsg:     fmt.Sprintf("gagal membaca file: %v", err),
						})
						return
					}
					defer fProv.Close()

					proxyReader := b.NewProxyReader(fProv)
					defer proxyReader.Close()

					apiKey := cfgMap[provName]

					// Providers akan membuat multipart stream mereka sendiri secara internal
					resMessage, err := providers.UploadToProvider(provName, apiKey, proxyReader, fileName, fileSize)

					if err != nil {
						results.Store(provName, color.RedString("API Error: %v", err))
						// Catat kegagalan ke histori
						history.SaveRecord(history.UploadRecord{
							FileName:     fileName,
							FileSize:     fileSize,
							ProviderName: provName,
							Status:       "gagal",
							ErrorMsg:     err.Error(),
						})
						return
					}

					results.Store(provName, ui.Tosca("Berhasil -> "+resMessage))

					// Catat keberhasilan ke histori
					history.SaveRecord(history.UploadRecord{
						FileName:     fileName,
						FileSize:     fileSize,
						ProviderName: provName,
						ResultURL:    resMessage,
						Status:       "berhasil",
					})

				}(provider, bar)
			}

			wg.Wait()
			pool.Stop()
			ui.FixTerminalFlicker()

			fmt.Printf("\n%s\n", ui.HiCyan(fmt.Sprintf("=== STATUS AKHIR UPLOAD FILE [%d/%d] ===", idx+1, len(filePaths))))
			for _, prov := range selectedProviders {
				statusMsg, ok := results.Load(prov)
				if !ok {
					statusMsg = "Error Internal / Crash"
				}
				fmt.Printf("%s : %v\n", ui.Cyan(fmt.Sprintf("%-12s", prov)), statusMsg)
			}
			fmt.Println()
		} // end for filePaths loop

		fmt.Println(ui.Tosca(fmt.Sprintf("\n✅ SEMUA FILE DALAM ANTRIAN (%d File) TELAH SELESAI DIUPLOAD!\n", len(filePaths))))

		// Menjalankan tindakan setelah selesai
		if postAction != "Do nothing (Default)" {
			fmt.Printf("\n%s\n", ui.Magenta("=== POST-UPLOAD ACTION ==="))
			switch postAction {
			case "Shutdown PC":
				fmt.Println(ui.HiCyan("Mengeksekusi Shutdown dalam 30 detik..."))
				exec.Command("shutdown", "/s", "/t", "30").Run()
			case "Sleep PC":
				fmt.Println(ui.HiCyan("Mengeksekusi Sleep..."))
				exec.Command("rundll32.exe", "powrprof.dll,SetSuspendState", "0,1,0").Run()
			case "Lock System":
				fmt.Println(ui.HiCyan("Mengunci Sistem..."))
				exec.Command("rundll32.exe", "user32.dll,LockWorkStation").Run()
			case "Quit JinwooUploader":
				fmt.Println(ui.HiCyan("Keluar dari JinwooUploader..."))
				os.Exit(0)
			}
		}
	} // end if
	} // end for loop
} // end func main