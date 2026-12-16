package sink

import (
	"context"
	"fmt"
	"net/url"

	"github.com/jackc/pgx/v5/pgxpool"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// SecretReader reads Kubernetes credentials for sink construction.
type SecretReader interface {
	GetSecret(ctx context.Context, namespace string, name string) (*corev1.Secret, error)
}

type clientSecretReader struct {
	client client.Client
}

// NewClientSecretReader adapts a controller-runtime client.
func NewClientSecretReader(kubernetesClient client.Client) SecretReader {
	return &clientSecretReader{client: kubernetesClient}
}

func (reader *clientSecretReader) GetSecret(
	ctx context.Context,
	namespace string,
	name string,
) (*corev1.Secret, error) {
	if reader == nil || reader.client == nil {
		return nil, fmt.Errorf("secret reader client is nil")
	}
	var secret corev1.Secret
	if err := reader.client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &secret); err != nil {
		return nil, fmt.Errorf("get Secret %s/%s: %w", namespace, name, err)
	}
	return &secret, nil
}

// PostgreSQLConnection resolves a DSN from an explicit Secret or a CNPG owner
// Secret without logging credential values.
func PostgreSQLConnection(
	ctx context.Context,
	reader SecretReader,
	namespace string,
	databaseName string,
	secretName string,
) (*pgxpool.Pool, error) {
	if reader == nil {
		return nil, fmt.Errorf("secret reader is required")
	}
	name := secretName
	if name == "" {
		name = fmt.Sprintf("%s-owner", databaseName)
	}
	secret, err := reader.GetSecret(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	username, err := decodeCredential(secret, "username")
	if err != nil {
		return nil, fmt.Errorf("credential Secret %s/%s: %w", namespace, name, err)
	}
	databaseCredential, err := databaseCredentialFromSecret(secret)
	if err != nil {
		return nil, fmt.Errorf("credential Secret %s/%s: %w", namespace, name, err)
	}
	database := string(secret.Data["dbname"])
	if database == "" {
		database = databaseName
	}
	host := string(secret.Data["host"])
	if host == "" {
		host = fmt.Sprintf("%s-rw", databaseName)
	}
	port := string(secret.Data["port"])
	if port == "" {
		port = "5432"
	}
	sslMode := string(secret.Data["sslmode"])
	if sslMode == "" {
		sslMode = "prefer"
	}
	if err := validateSSLMode(sslMode); err != nil {
		return nil, fmt.Errorf("credential Secret %s/%s: %w", namespace, name, err)
	}
	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(username, databaseCredential),
		Host:   fmt.Sprintf("%s:%s", host, port),
		Path:   "/" + database,
	}
	dsn.RawQuery = "sslmode=" + url.QueryEscape(sslMode)
	pool, err := pgxpool.New(ctx, dsn.String())
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL connection pool: %w", err)
	}
	return pool, nil
}

func validateSSLMode(mode string) error {
	switch mode {
	case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		return nil
	default:
		return fmt.Errorf("unsupported sslmode %q", mode)
	}
}

func databaseCredentialFromSecret(secret *corev1.Secret) (string, error) {
	for _, key := range []string{"password", "password-file"} {
		if credential := string(secret.Data[key]); credential != "" {
			return credential, nil
		}
	}
	return "", fmt.Errorf("key password or password-file is required")
}

func decodeCredential(secret *corev1.Secret, key string) (string, error) {
	if secret == nil {
		return "", fmt.Errorf("secret is nil")
	}
	value := secret.Data[key]
	if len(value) == 0 {
		return "", fmt.Errorf("key %s is required", key)
	}
	return string(value), nil
}
