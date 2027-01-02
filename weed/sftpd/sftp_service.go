// sftp_service.go
package sftpd

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"github.com/seaweedfs/seaweedfs/weed/sftpd/auth"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc"
)

// pkg/sftp advertises hardlink and statvfs by default, which weed does not
// implement. The list is package-level state in pkg/sftp; weed's SFTP server is
// its only user in this binary, so set it once before any session starts.
func init() {
	if err := sftp.SetSFTPExtensions("posix-rename@openssh.com"); err != nil {
		glog.Errorf("sftp: set advertised extensions: %v", err)
	}
}

// SFTPService holds configuration for the SFTP service.
type SFTPService struct {
	options     SFTPServiceOptions
	userStore   user.Store
	authManager *auth.Manager
	downloads   *downloads
}

// SFTPServiceOptions contains all configuration options for the SFTP service.
type SFTPServiceOptions struct {
	GrpcDialOption grpc.DialOption
	DataCenter     string
	FilerGroup     string
	Filer          pb.ServerAddress

	// SSH Configuration
	SshPrivateKey  string        // Legacy single host key
	HostKeysFolder string        // Multiple host keys for different algorithms
	AuthMethods    []string      // Enabled auth methods: "password", "publickey", "certificate"
	MaxAuthTries   int           // Limit authentication attempts
	BannerMessage  string        // Pre-auth banner message
	LoginGraceTime time.Duration // Timeout for authentication

	// Connection Management
	ClientAliveInterval time.Duration // Keep-alive check interval
	ClientAliveCountMax int           // Max missed keep-alives before disconnect

	// User Management
	UserStoreFile string // Path to user store file

	// Certificate Authentication
	TrustedUserCAKeysFile string // Path to file with trusted user CA public keys (OpenSSH authorized_keys format)

	BucketsDir string // S3 buckets folder on the filer

	// SSEKeyManager serves the plaintext of SSE-S3 objects when non-nil and
	// configured. It is private to this gateway; SSE-KMS and SSE-C stay refused.
	SSEKeyManager *s3_sse.SSES3KeyManager
}

// NewSFTPService creates a new service instance.
func NewSFTPService(options *SFTPServiceOptions) *SFTPService {
	service := SFTPService{options: *options, downloads: newDownloads(options)}

	// Initialize user store
	userStore, err := user.NewFileStore(options.UserStoreFile)
	if err != nil {
		glog.Fatalf("Failed to initialize user store: %v", err)
	}
	service.userStore = userStore

	// Initialize auth manager
	authManager, err := auth.NewManager(userStore, options.AuthMethods, options.TrustedUserCAKeysFile)
	if err != nil {
		glog.Fatalf("Failed to initialize auth manager: %v", err)
	}
	service.authManager = authManager

	return &service
}

// Serve accepts incoming connections on the provided listener and handles them.
func (s *SFTPService) Serve(listener net.Listener) error {
	// Build SSH server config
	sshConfig, err := s.buildSSHConfig()
	if err != nil {
		return fmt.Errorf("failed to create SSH config: %w", err)
	}

	glog.V(0).Infof("Starting Seaweed SFTP service on %s", listener.Addr().String())

	err = util.AcceptEach(listener, func(conn net.Conn) {
		go s.handleSSHConnection(conn, sshConfig)
	})
	return fmt.Errorf("failed to accept incoming connection: %w", err)
}

// buildSSHConfig creates the SSH server configuration with proper authentication.
func (s *SFTPService) buildSSHConfig() (*ssh.ServerConfig, error) {
	// Get base config from auth manager
	config := s.authManager.GetSSHServerConfig()

	// Set additional options
	config.MaxAuthTries = s.options.MaxAuthTries
	config.BannerCallback = func(conn ssh.ConnMetadata) string {
		return s.options.BannerMessage
	}
	config.ServerVersion = "SSH-2.0-SeaweedFS-SFTP" // Custom server version

	hostKeysAdded := 0
	// Add legacy host key if specified
	if s.options.SshPrivateKey != "" {
		if err := s.addHostKey(config, s.options.SshPrivateKey); err != nil {
			return nil, err
		}
		hostKeysAdded++
	}

	// Add all host keys from the specified folder
	if s.options.HostKeysFolder != "" {
		files, err := os.ReadDir(s.options.HostKeysFolder)
		if err != nil {
			return nil, fmt.Errorf("failed to read host keys folder: %w", err)
		}
		for _, file := range files {
			if file.IsDir() {
				continue // Skip directories
			}

			keyPath := filepath.Join(s.options.HostKeysFolder, file.Name())
			if err := s.addHostKey(config, keyPath); err != nil {
				// Log the error but continue with other keys
				glog.V(0).Info(fmt.Sprintf("Failed to add host key %s: %v", keyPath, err))
				continue
			}
			hostKeysAdded++
		}

		if hostKeysAdded == 0 {
			glog.V(0).Info(fmt.Sprintf("Warning: no valid host keys found in folder %s", s.options.HostKeysFolder))
		}
	}

	// Ensure we have at least one host key
	if hostKeysAdded == 0 {
		return nil, fmt.Errorf("no host keys provided")
	}
	return config, nil
}

// addHostKey adds a host key to the SSH server configuration.
func (s *SFTPService) addHostKey(config *ssh.ServerConfig, keyPath string) error {
	keyBytes, err := os.ReadFile(keyPath)
	if err != nil {
		return fmt.Errorf("failed to read host key %s: %v", keyPath, err)
	}

	// Try parsing as private key
	signer, err := ssh.ParsePrivateKey(keyBytes)
	if err != nil {
		// Try parsing with passphrase if available
		if passphraseErr, ok := err.(*ssh.PassphraseMissingError); ok {
			return fmt.Errorf("host key %s requires passphrase: %v", keyPath, passphraseErr)
		}
		return fmt.Errorf("failed to parse host key %s: %v", keyPath, err)
	}
	config.AddHostKey(signer)
	glog.V(0).Infof("Added host key %s (%s)", keyPath, signer.PublicKey().Type())
	return nil
}

// handleSSHConnection handles an incoming SSH connection.
func (s *SFTPService) handleSSHConnection(conn net.Conn, config *ssh.ServerConfig) {
	// Set connection deadline for handshake
	_ = conn.SetDeadline(time.Now().Add(s.options.LoginGraceTime))

	// Perform SSH handshake
	sshConn, chans, reqs, err := ssh.NewServerConn(conn, config)
	if err != nil {
		glog.Errorf("Failed to handshake: %v", err)
		conn.Close()
		return
	}

	// Clear deadline after successful handshake
	_ = conn.SetDeadline(time.Time{})

	// Set up connection monitoring
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start keep-alive monitoring
	go s.monitorConnection(ctx, sshConn)

	principal := auth.PrincipalFromPermissions(sshConn.Permissions)
	if principal == nil {
		glog.Errorf("No principal resolved for SSH connection from %s", sshConn.RemoteAddr())
		sshConn.Close()
		return
	}
	username := principal.Name()
	glog.V(0).Infof("New SSH connection from %s (%s) as user %s",
		sshConn.RemoteAddr(), sshConn.ClientVersion(), username)

	// Create user-specific filesystem
	userFs := NewSftpServer(
		s.options.Filer,
		s.options.GrpcDialOption,
		s.options.DataCenter,
		s.options.FilerGroup,
		principal,
		s.options.BucketsDir,
	)
	userFs.downloads = s.downloads
	userFs.sseKeyManager = s.options.SSEKeyManager

	// Ensure home directory exists with proper permissions
	if err := userFs.EnsureHomeDirectory(); err != nil {
		glog.Errorf("Failed to ensure home directory for user %s: %v", username, err)
		// We don't close the connection here, as the user might still be able to access other directories
	}

	// Handle SSH requests and channels
	go ssh.DiscardRequests(reqs)
	for newChannel := range chans {
		go s.handleChannel(ctx, newChannel, &userFs)
	}
}

// monitorConnection monitors an SSH connection with keep-alives.
func (s *SFTPService) monitorConnection(ctx context.Context, sshConn *ssh.ServerConn) {
	if s.options.ClientAliveInterval <= 0 {
		return
	}

	ticker := time.NewTicker(s.options.ClientAliveInterval)
	defer ticker.Stop()

	missedCount := 0

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Send keep-alive request
			_, _, err := sshConn.SendRequest("keepalive@openssh.com", true, nil)
			if err != nil {
				missedCount++
				glog.V(0).Infof("Keep-alive missed for %s: %v (%d/%d)",
					sshConn.RemoteAddr(), err, missedCount, s.options.ClientAliveCountMax)

				if missedCount >= s.options.ClientAliveCountMax {
					glog.Warningf("Closing unresponsive connection from %s", sshConn.RemoteAddr())
					sshConn.Close()
					return
				}
			} else {
				missedCount = 0
			}
		}
	}
}

// handleChannel handles a single SSH channel.
func (s *SFTPService) handleChannel(ctx context.Context, newChannel ssh.NewChannel, fs *SftpServer) {
	if newChannel.ChannelType() != "session" {
		_ = newChannel.Reject(ssh.UnknownChannelType, "unknown channel type")
		return
	}

	if fs.sessions.Add(1) > maxSessions {
		fs.sessions.Add(-1)
		_ = newChannel.Reject(ssh.ResourceShortage, "too many sessions on this connection")
		return
	}
	channel, requests, err := newChannel.Accept()
	if err != nil {
		fs.sessions.Add(-1)
		glog.Errorf("Could not accept channel: %v", err)
		return
	}

	go func(in <-chan *ssh.Request) {
		defer fs.sessions.Add(-1)
		// in closes when the client closes the channel, which ends this
		// channel's exec even while the connection stays open
		channelCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		// a channel runs one command or one SFTP session, as with OpenSSH
		started := false
		for req := range in {
			switch req.Type {
			case "subsystem":
				var sub subsystemRequest
				if !started && ssh.Unmarshal(req.Payload, &sub) == nil && sub.Name == "sftp" {
					started = true
					_ = req.Reply(true, nil)
					if err := handleSFTP(channel, fs); err != nil {
						glog.Errorf("SFTP server finished with error: %v", err)
					} else {
						glog.V(0).Info("SFTP client exited session.")
					}
				} else {
					_ = req.Reply(false, nil)
				}
			case "exec":
				var exec execRequest
				if started || ssh.Unmarshal(req.Payload, &exec) != nil {
					_ = req.Reply(false, nil)
					continue
				}
				started = true
				_ = req.Reply(true, nil)
				go s.handleExec(channelCtx, channel, fs, exec.Command)
			default:
				_ = req.Reply(false, nil)
			}
		}
	}(requests)
}

// handleSFTP serves one SFTP session on rw until the client disconnects.
func handleSFTP(rw io.ReadWriteCloser, fs *SftpServer) error {
	return serveSFTP(rw, sftp.Handlers{
		FileGet:  fs,
		FilePut:  fs,
		FileCmd:  fs,
		FileList: fs,
	})
}

func serveSFTP(rw io.ReadWriteCloser, handlers sftp.Handlers) error {
	// Start at virtual root "/" - toAbsolutePath translates this to the user's HomeDir
	server := sftp.NewRequestServer(newRequestLimiter(rw), handlers, sftp.WithStartDirectory("/"))
	defer server.Close()
	if err := server.Serve(); err != nil && err != io.EOF {
		return err
	}
	return nil
}

// Reload reloads the user store from disk, useful for HUP signal handling
func (s *SFTPService) Reload() {
	glog.V(0).Info("Reload SFTP server...")
	if fileStore, ok := s.userStore.(*user.FileStore); ok {
		if err := fileStore.Reload(); err != nil {
			glog.Errorf("Failed to reload user store: %v", err)
		} else {
			glog.V(0).Info("Successfully reloaded SFTP user store")
		}
	}
}
