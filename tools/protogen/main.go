package main

import (
	"archive/zip"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	protocVersion        = "36.0"
	protocGenGoVersion   = "v1.36.12"
	protocGenGRPCVersion = "v1.6.2"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "generate proto:", err)
		os.Exit(1)
	}
}

func run() error {
	repositoryRoot, err := os.Getwd()
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(repositoryRoot, "api", "srp", "v1", "relay.proto")); err != nil {
		return errors.New("run this command from the repository root")
	}
	platform, err := protocPlatform()
	if err != nil {
		return err
	}
	toolsDirectory := filepath.Join(repositoryRoot, ".tools")
	pluginDirectory := filepath.Join(toolsDirectory, "bin")
	protocDirectory := filepath.Join(toolsDirectory, "protoc-"+protocVersion+"-"+platform)
	if err := os.MkdirAll(pluginDirectory, 0o755); err != nil {
		return err
	}

	protocPath := filepath.Join(protocDirectory, "bin", executableName("protoc"))
	if _, err := os.Stat(protocPath); errors.Is(err, os.ErrNotExist) {
		archiveName := fmt.Sprintf("protoc-%s-%s.zip", protocVersion, platform)
		archivePath := filepath.Join(toolsDirectory, archiveName)
		if _, statErr := os.Stat(archivePath); errors.Is(statErr, os.ErrNotExist) {
			uri := fmt.Sprintf("https://github.com/protocolbuffers/protobuf/releases/download/v%s/%s", protocVersion, archiveName)
			if err := download(uri, archivePath); err != nil {
				return err
			}
		}
		if err := extractZip(archivePath, protocDirectory); err != nil {
			return err
		}
	}

	if err := installPlugin(pluginDirectory, "google.golang.org/protobuf/cmd/protoc-gen-go@"+protocGenGoVersion); err != nil {
		return err
	}
	if err := installPlugin(pluginDirectory, "google.golang.org/grpc/cmd/protoc-gen-go-grpc@"+protocGenGRPCVersion); err != nil {
		return err
	}

	command := exec.Command(protocPath,
		"--proto_path="+repositoryRoot,
		"--go_out="+repositoryRoot,
		"--go_opt=paths=source_relative",
		"--go-grpc_out="+repositoryRoot,
		"--go-grpc_opt=paths=source_relative",
		filepath.Join(repositoryRoot, "api", "srp", "v1", "relay.proto"),
	)
	command.Env = append(os.Environ(), "PATH="+pluginDirectory+string(os.PathListSeparator)+os.Getenv("PATH"))
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		return err
	}
	fmt.Println("Generated api/srp/v1/relay.pb.go and relay_grpc.pb.go.")
	return nil
}

func protocPlatform() (string, error) {
	switch runtime.GOOS + "/" + runtime.GOARCH {
	case "windows/amd64":
		return "win64", nil
	case "linux/amd64":
		return "linux-x86_64", nil
	case "linux/arm64":
		return "linux-aarch_64", nil
	case "darwin/amd64", "darwin/arm64":
		return "osx-universal_binary", nil
	default:
		return "", fmt.Errorf("unsupported protoc host %s/%s", runtime.GOOS, runtime.GOARCH)
	}
}

func executableName(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

func installPlugin(directory, module string) error {
	command := exec.Command("go", "install", module)
	command.Env = append(os.Environ(), "GOBIN="+directory)
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		return fmt.Errorf("install %s: %w", module, err)
	}
	return nil
}

func download(uri, destination string) error {
	client := &http.Client{Timeout: 2 * time.Minute}
	response, err := client.Get(uri)
	if err != nil {
		return fmt.Errorf("download %s: %w", uri, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: HTTP %s", uri, response.Status)
	}
	temporary := destination + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(file, response.Body)
	closeErr := file.Close()
	if copyErr != nil {
		_ = os.Remove(temporary)
		return copyErr
	}
	if closeErr != nil {
		_ = os.Remove(temporary)
		return closeErr
	}
	return os.Rename(temporary, destination)
}

func extractZip(archivePath, destination string) error {
	archive, err := zip.OpenReader(archivePath)
	if err != nil {
		return err
	}
	defer archive.Close()
	destinationClean := filepath.Clean(destination) + string(os.PathSeparator)
	for _, entry := range archive.File {
		outputPath := filepath.Join(destination, entry.Name)
		if !strings.HasPrefix(filepath.Clean(outputPath)+string(os.PathSeparator), destinationClean) {
			return fmt.Errorf("archive contains unsafe path %q", entry.Name)
		}
		if entry.FileInfo().IsDir() {
			if err := os.MkdirAll(outputPath, 0o755); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
			return err
		}
		input, err := entry.Open()
		if err != nil {
			return err
		}
		mode := entry.Mode()
		if mode == 0 {
			mode = 0o644
		}
		output, err := os.OpenFile(outputPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
		if err != nil {
			input.Close()
			return err
		}
		_, copyErr := io.Copy(output, input)
		inputCloseErr := input.Close()
		outputCloseErr := output.Close()
		if copyErr != nil {
			return copyErr
		}
		if inputCloseErr != nil {
			return inputCloseErr
		}
		if outputCloseErr != nil {
			return outputCloseErr
		}
	}
	return nil
}
