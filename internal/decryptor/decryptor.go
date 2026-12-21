/*
Copyright 2020 The Flux authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package decryptor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	gcpkmsapi "cloud.google.com/go/kms/apiv1"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	cryptov1 "github.com/fluxcd/pkg/apis/crypto/v1"
	"github.com/fluxcd/pkg/auth"
	"github.com/fluxcd/pkg/auth/aws"
	"github.com/fluxcd/pkg/auth/azure"
	"github.com/fluxcd/pkg/auth/gcp"
	"github.com/fluxcd/pkg/cache"
	fluxbroker "github.com/fluxcd/pkg/spiffe/brokerapi"
	"github.com/getsops/sops/v3"
	"github.com/getsops/sops/v3/aes"
	"github.com/getsops/sops/v3/age"
	"github.com/getsops/sops/v3/cmd/sops/common"
	"github.com/getsops/sops/v3/cmd/sops/formats"
	"github.com/getsops/sops/v3/config"
	"github.com/getsops/sops/v3/keyservice"
	"github.com/getsops/sops/v3/pgp"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cuev1 "github.com/addreas/cue-controller/api/v1"
	intawskms "github.com/addreas/cue-controller/internal/sops/awskms"
	intazkv "github.com/addreas/cue-controller/internal/sops/azkv"
	intkeyservice "github.com/addreas/cue-controller/internal/sops/keyservice"
)

const (
	// DecryptionProviderSOPS is the SOPS provider name.
	DecryptionProviderSOPS = "sops"
	// DecryptionPGPExt is the extension of the file containing an armored PGP
	// key.
	DecryptionPGPExt = ".asc"
	// DecryptionAgeExt is the extension of the file containing an age key
	// file.
	DecryptionAgeExt = ".agekey"
	// DecryptionVaultTokenFileName is the name of the file containing the
	// OpenBao/Vault token.
	DecryptionVaultTokenFileName = "sops.vault-token"
	// DecryptionAWSKmsFile is the name of the file containing the AWS KMS
	// credentials.
	DecryptionAWSKmsFile = "sops.aws-kms"
	// DecryptionAzureAuthFile is the name of the file containing the Azure
	// credentials.
	DecryptionAzureAuthFile = "sops.azure-kv"
	// DecryptionGCPCredsFile is the name of the file containing the GCP
	// credentials.
	DecryptionGCPCredsFile = "sops.gcp-kms"
	// maxEncryptedFileSize is the max allowed file size in bytes of an encrypted
	// file.
	maxEncryptedFileSize int64 = 5 << 20
	// unsupportedFormat is used to signal no sopsFormatToMarkerBytes format was
	// detected by detectFormatFromMarkerBytes.
	unsupportedFormat = formats.Format(-1)
)

var (
	// sopsFormatToString is the counterpart to
	// https://github.com/mozilla/sops/blob/v3.7.2/cmd/sops/formats/formats.go#L16
	sopsFormatToString = map[formats.Format]string{
		formats.Binary: "binary",
		formats.Dotenv: "dotenv",
		formats.Ini:    "INI",
		formats.Json:   "JSON",
		formats.Yaml:   "YAML",
	}
	// sopsFormatToMarkerBytes contains a list of formats and their byte
	// order markers, used to detect if a Secret data field is SOPS' encrypted.
	sopsFormatToMarkerBytes = map[formats.Format][]byte{
		// formats.Binary is a JSON envelop at encrypted rest
		formats.Binary: []byte("\"mac\": \"ENC["),
		formats.Dotenv: []byte("sops_mac=ENC["),
		formats.Ini:    []byte("[sops]"),
		formats.Json:   []byte("\"mac\": \"ENC["),
		formats.Yaml:   []byte("mac: ENC["),
	}
)

// Decryptor performs decryption operations for a v1.Kustomization.
// The only supported decryption provider at present is
// DecryptionProviderSOPS.
type Decryptor struct {
	// root is the root for file system operations. Any (relative) path or
	// symlink is not allowed to traverse outside this path.
	root string
	// client is the Kubernetes client used to e.g. retrieve Secrets with.
	client client.Client
	// kustomization is the v1.Kustomization we are decrypting for.
	// The v1.Decryption of the object is used to ImportKeys().
	cueExport *cuev1.CueExport
	// maxFileSize is the max size in bytes a file is allowed to have to be
	// decrypted. Defaults to maxEncryptedFileSize.
	maxFileSize int64
	// checkSopsMac instructs the decryptor to perform the SOPS data integrity
	// check using the MAC. Not enabled by default, as arbitrary data gets
	// injected into most resources, causing the integrity check to fail.
	// Mostly kept around for feature completeness and documentation purposes.
	checkSopsMac bool
	// tokenCache is the cache for token credentials.
	tokenCache *cache.TokenCache
	// spiffeBroker fetches JWT-SVIDs for the SPIFFE credential provider.
	spiffeBroker fluxbroker.Interface
	// defaultServiceAccount is the default ServiceAccount name used
	// for decryption authentication when the Kustomization does not
	// specify one in .spec.decryption.serviceAccountName.
	defaultServiceAccount string
	// serviceAccountOnce guards the lazy resolution of the decryption
	// ServiceAccount.
	serviceAccountOnce sync.Once
	serviceAccount     *corev1.ServiceAccount
	serviceAccountErr  error

	// gnuPGHome is the absolute path of the GnuPG home directory used to
	// decrypt PGP data. When empty, the systems' GnuPG keyring is used.
	// When set, ImportKeys() imports found PGP keys into this keyring.
	gnuPGHome pgp.GnuPGHome
	// ageIdentities is the set of age identities available to the decryptor.
	ageIdentities age.ParsedIdentities
	// vaultToken is the OpenBao/Vault token used to authenticate towards
	// any Vault server.
	vaultToken string
	// vaultK8sAuth obtains an OpenBao/Vault token for the Vault server
	// at the given address using the Kubernetes auth method, by exchanging a
	// token of the decryption ServiceAccount. It is only set when no static
	// vaultToken was imported and a decryption ServiceAccount is resolvable.
	vaultK8sAuth func(ctx context.Context, vaultAddress string) (string, error)
	// vaultConfigMap is the NamespacedName of a ConfigMap mapping
	// Vault/OpenBao addresses to the login path to use for each, used by
	// vaultK8sAuth. It also acts as an allowlist of trusted Vault servers.
	// When nil, Vault ServiceAccount-token authentication is disabled.
	vaultConfigMap *types.NamespacedName
	// awsCredentialsProvider is the AWS credentials provider object used to authenticate
	// towards any AWS KMS.
	awsCredentialsProvider func(region string) awssdk.CredentialsProvider
	// azureTokenCredential is the Azure credential token used to authenticate towards
	// any Azure Key Vault.
	azureTokenCredential azcore.TokenCredential
	// gcpTokenSource is the GCP token source used to authenticate towards
	// any GCP KMS.
	gcpTokenSource oauth2.TokenSource

	// keyServices are the SOPS keyservice.KeyServiceClient's available to the
	// decryptor.
	keyServices      []keyservice.KeyServiceClient
	localServiceOnce sync.Once

	// sopsAgeSecret is the NamespacedName of the Secret containing
	// a fallback SOPS age decryption key.
	sopsAgeSecret *types.NamespacedName
}

// New creates a new Decryptor, with a temporary GnuPG
// home directory to Decryptor.ImportKeys() into.
func New(client client.Client, cueExport *cuev1.CueExport, opts ...Option) (*Decryptor, func(), error) {
	gnuPGHome, err := pgp.NewGnuPGHome()
	if err != nil {
		return nil, nil, fmt.Errorf("cannot create decryptor: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(gnuPGHome.String()) }
	d := &Decryptor{
		client:      client,
		cueExport:   cueExport,
		maxFileSize: maxEncryptedFileSize,
		gnuPGHome:   gnuPGHome,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d, cleanup, nil
}

// IsDecryptionDisabled checks if the given object has the decrypt: disabled annotation set
func IsDecryptionDisabled(annotations map[string]string) bool {
	return annotations != nil &&
		strings.EqualFold(annotations[fmt.Sprintf("%s/decrypt", cuev1.GroupVersion.Group)], cuev1.DisabledValue)
}

// IsEncryptedSecret checks if the given object is a Kubernetes Secret encrypted
// with Mozilla SOPS.
func IsEncryptedSecret(object *unstructured.Unstructured) bool {
	if object.GetKind() == "Secret" && object.GetAPIVersion() == "v1" {
		if _, found, _ := unstructured.NestedFieldNoCopy(object.Object, "sops"); found {
			return true
		}
	}
	return false
}

// ImportKeys imports the DecryptionProviderSOPS keys from the data values of
// the Secret referenced in the Kustomization's v1.Decryption spec.
// It returns an error if the Secret cannot be retrieved, or if one of the
// imports fails.
// Imports do not have an effect after the first call to SopsDecryptWithFormat(),
// which initializes and caches SOPS' (local) key service server.
// For the import of PGP keys, the Decryptor must be configured with
// an absolute GnuPG home directory path.
func (d *Decryptor) ImportKeys(ctx context.Context) error {
	if d.cueExport.Spec.Decryption == nil ||
		(d.cueExport.Spec.Decryption.SecretRef == nil && d.sopsAgeSecret == nil) {
		return nil
	}

	provider := d.cueExport.Spec.Decryption.Provider
	switch provider {
	case DecryptionProviderSOPS:
		secretRef := d.cueExport.Spec.Decryption.SecretRef

		// We handle the SOPS age global decryption separately, as most of the other
		// decryption providers already support global decryption in other ways, and
		// we don't want to introduce duplicate methods of achieving the same.
		// Furthermore, allowing e.g. cloud provider credentials to be fetched
		// from this global secret would prevent workload identity from working.
		if secretRef == nil && d.sopsAgeSecret != nil {
			var secret corev1.Secret
			if err := d.client.Get(ctx, *d.sopsAgeSecret, &secret); err != nil {
				if apierrors.IsNotFound(err) {
					return err
				}
				return fmt.Errorf("cannot get %s SOPS age decryption Secret '%s': %w", provider, *d.sopsAgeSecret, err)
			}
			for name, value := range secret.Data {
				if filepath.Ext(name) == DecryptionAgeExt {
					if err := d.ageIdentities.Import(string(value)); err != nil {
						return fmt.Errorf("failed to import '%s' data from %s SOPS age decryption Secret '%s': %w",
							name, provider, *d.sopsAgeSecret, err)
					}
				}
			}
			return nil
		}

		secretName := types.NamespacedName{
			Namespace: d.cueExport.GetNamespace(),
			Name:      secretRef.Name,
		}

		var secret corev1.Secret
		if err := d.client.Get(ctx, secretName, &secret); err != nil {
			if apierrors.IsNotFound(err) {
				return err
			}
			return fmt.Errorf("cannot get %s decryption Secret '%s': %w", provider, secretName, err)
		}

		var err error
		for name, value := range secret.Data {
			switch filepath.Ext(name) {
			case DecryptionPGPExt:
				if err = d.gnuPGHome.Import(value); err != nil {
					return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
				}
			case DecryptionAgeExt:
				if err = d.ageIdentities.Import(string(value)); err != nil {
					return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
				}
			case filepath.Ext(DecryptionVaultTokenFileName):
				if name == DecryptionVaultTokenFileName {
					token := string(value)
					token = strings.Trim(strings.TrimSpace(token), "\n")
					d.vaultToken = token
				}
			case filepath.Ext(DecryptionAWSKmsFile):
				if name == DecryptionAWSKmsFile {
					awsCreds, err := intawskms.LoadStaticCredentialsFromYAML(value)
					if err != nil {
						return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
					}
					d.awsCredentialsProvider = func(string) awssdk.CredentialsProvider { return awsCreds }
				}
			case filepath.Ext(DecryptionAzureAuthFile):
				if name == DecryptionAzureAuthFile {
					conf := intazkv.AADConfig{}
					if err = intazkv.LoadAADConfigFromBytes(value, &conf); err != nil {
						return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
					}
					azureToken, err := intazkv.TokenCredentialFromAADConfig(conf)
					if err != nil {
						return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
					}
					d.azureTokenCredential = azureToken
				}
			case filepath.Ext(DecryptionGCPCredsFile):
				if name == DecryptionGCPCredsFile {
					creds, err := google.CredentialsFromJSON(ctx,
						bytes.Trim(value, "\n"), gcpkmsapi.DefaultAuthScopes()...)
					if err != nil {
						return fmt.Errorf("failed to import '%s' data from %s decryption Secret '%s': %w", name, provider, secretName, err)
					}
					d.gcpTokenSource = creds.TokenSource
				}
			}
		}
	}
	return nil
}

// SetAuthOptions configures secret-less authentication for SOPS decryption.
// The decryption ServiceAccount and the authentication specs are resolved
// lazily, only when a cloud KMS or Vault backend is actually used.
func (d *Decryptor) SetAuthOptions(ctx context.Context) error {
	if d.cueExport.Spec.Decryption == nil ||
		d.cueExport.Spec.Decryption.Provider != DecryptionProviderSOPS {
		return nil
	}

	if d.awsCredentialsProvider == nil {
		d.awsCredentialsProvider = d.newAWSCredentialsProvider(ctx)
	}

	if d.azureTokenCredential == nil {
		d.azureTokenCredential = &lazyAzureTokenCredential{d: d, ctx: ctx}
	}

	if d.gcpTokenSource == nil {
		d.gcpTokenSource = &lazyGCPTokenSource{d: d, ctx: ctx}
	}

	if d.vaultToken == "" && (d.vaultConfigMap != nil || d.decryptionServiceAccountName() != "") {
		d.vaultK8sAuth = d.newLazyVaultK8sAuthFunc()
	}
	return nil
}

// decryptionServiceAccountName returns the configured decryption ServiceAccount
// name, falling back to the controller default.
func (d *Decryptor) decryptionServiceAccountName() string {
	if d.cueExport.Spec.Decryption == nil {
		return ""
	}
	if name := d.cueExport.Spec.Decryption.ServiceAccountName; name != "" {
		return name
	}
	return d.defaultServiceAccount
}

// getServiceAccount resolves the decryption ServiceAccount lazily. It returns
// nil when neither the Kustomization nor the controller configures one.
func (d *Decryptor) getServiceAccount(ctx context.Context) (*corev1.ServiceAccount, error) {
	d.serviceAccountOnce.Do(func() {
		saName := d.decryptionServiceAccountName()
		if saName == "" {
			return
		}
		sa := &corev1.ServiceAccount{}
		saRef := types.NamespacedName{Namespace: d.cueExport.GetNamespace(), Name: saName}
		if err := d.client.Get(ctx, saRef, sa); err != nil {
			d.serviceAccountErr = fmt.Errorf("failed to get decryption service account '%s': %w", saRef, err)
			return
		}
		d.serviceAccount = sa
	})
	return d.serviceAccount, d.serviceAccountErr
}

// buildDecryptionSpec builds the decryption specification from the
// ServiceAccount annotations, if any, for the given service provider. An empty
// provider builds only the provider-agnostic spec.
func (d *Decryptor) buildDecryptionSpec(sa *corev1.ServiceAccount, provider string) (*cryptov1.Spec, error) {
	buildOpts := []cryptov1.Option{}
	if sa != nil {
		buildOpts = append(buildOpts, cryptov1.WithAnnotations(sa.Annotations))
	}
	if provider != "" {
		buildOpts = append(buildOpts, cryptov1.WithServiceProvider(provider))
	}
	if d.vaultConfigMap != nil {
		buildOpts = append(buildOpts, cryptov1.WithSOPSVaultConfigMap())
	}
	return cryptov1.BuildSpec(buildOpts...)
}

// decryptionAuthOptions builds the base auth options for decryption.
func (d *Decryptor) decryptionAuthOptions(sa *corev1.ServiceAccount, spec *cryptov1.Spec) []auth.Option {
	opts := []auth.Option{
		auth.WithClient(d.client),
		auth.WithObject(cuev1.GroupVersion.Group, cuev1.CueExportKind, d.cueExport),
	}
	if sa != nil {
		opts = append(opts, auth.WithServiceAccountName(sa.Name))
	}
	if spec != nil {
		opts = append(opts, auth.OptionsFromSpec(spec.Auth)...)
	}
	if d.spiffeBroker != nil {
		opts = append(opts, auth.WithSPIFFEBrokerAPI(d.spiffeBroker))
	}
	return opts
}

// newAWSCredentialsProvider returns a lazy factory for AWS credentials used for
// decryption. The AWS service-provider spec is validated and the underlying
// provider is created only when an AWS KMS key is processed.
func (d *Decryptor) newAWSCredentialsProvider(ctx context.Context) func(region string) awssdk.CredentialsProvider {
	return func(region string) awssdk.CredentialsProvider {
		sa, err := d.getServiceAccount(ctx)
		if err != nil {
			return awssdk.CredentialsProviderFunc(func(context.Context) (awssdk.Credentials, error) {
				return awssdk.Credentials{}, err
			})
		}
		spec, err := d.buildDecryptionSpec(sa, cryptov1.ProviderAWS)
		if err != nil {
			return awssdk.CredentialsProviderFunc(func(context.Context) (awssdk.Credentials, error) {
				return awssdk.Credentials{}, err
			})
		}
		opts := d.decryptionAuthOptions(sa, spec)
		opts = append(opts, auth.WithAWSRegion(region))
		if d.tokenCache != nil {
			opts = append(opts,
				auth.WithCache(*d.tokenCache),
				auth.WithCacheOperation(cuev1.MetricDecryptWithAWS))
		}
		return aws.NewCredentialsProvider(ctx, opts...)
	}
}

// lazyAzureTokenCredential defers validation of the Azure service provider
// configuration and creation of the underlying credential until Azure Key
// Vault is actually used.
type lazyAzureTokenCredential struct {
	d    *Decryptor
	ctx  context.Context
	once sync.Once
	cred azcore.TokenCredential
	err  error
}

func (c *lazyAzureTokenCredential) GetToken(ctx context.Context, opts policy.TokenRequestOptions) (azcore.AccessToken, error) {
	c.once.Do(func() {
		sa, err := c.d.getServiceAccount(c.ctx)
		if err != nil {
			c.err = err
			return
		}
		spec, err := c.d.buildDecryptionSpec(sa, cryptov1.ProviderAzure)
		if err != nil {
			c.err = err
			return
		}
		authOpts := c.d.decryptionAuthOptions(sa, spec)
		if c.d.tokenCache != nil {
			authOpts = append(authOpts,
				auth.WithCache(*c.d.tokenCache),
				auth.WithCacheOperation(cuev1.MetricDecryptWithAzure))
		}
		c.cred = azure.NewTokenCredential(c.ctx, authOpts...)
	})
	if c.err != nil {
		return azcore.AccessToken{}, c.err
	}
	return c.cred.GetToken(ctx, opts)
}

// lazyGCPTokenSource defers validation of the GCP service provider
// configuration and creation of the underlying token source until GCP KMS is
// actually used.
type lazyGCPTokenSource struct {
	d    *Decryptor
	ctx  context.Context
	once sync.Once
	ts   oauth2.TokenSource
	err  error
}

func (s *lazyGCPTokenSource) Token() (*oauth2.Token, error) {
	s.once.Do(func() {
		sa, err := s.d.getServiceAccount(s.ctx)
		if err != nil {
			s.err = err
			return
		}
		spec, err := s.d.buildDecryptionSpec(sa, cryptov1.ProviderGCP)
		if err != nil {
			s.err = err
			return
		}
		authOpts := s.d.decryptionAuthOptions(sa, spec)
		if s.d.tokenCache != nil {
			authOpts = append(authOpts,
				auth.WithCache(*s.d.tokenCache),
				auth.WithCacheOperation(cuev1.MetricDecryptWithGCP))
		}
		s.ts = gcp.NewTokenSource(s.ctx, authOpts...)
	})
	if s.err != nil {
		return nil, s.err
	}
	return s.ts.Token()
}

// SopsDecryptWithFormat attempts to load a SOPS encrypted file using the store
// for the input format, gathers the data key for it from the key service,
// and then decrypts the file data with the retrieved data key.
// It returns the decrypted bytes in the provided output format, or an error.
func (d *Decryptor) SopsDecryptWithFormat(data []byte, inputFormat, outputFormat formats.Format) (_ []byte, err error) {
	defer func() {
		// It was discovered that malicious input and/or output instructions can
		// make SOPS panic. Recover from this panic and return as an error.
		if r := recover(); r != nil {
			err = fmt.Errorf("failed to emit encrypted %s file as decrypted %s: %v",
				sopsFormatToString[inputFormat], sopsFormatToString[outputFormat], r)
		}
	}()

	store := common.StoreForFormat(inputFormat, config.NewStoresConfig())

	tree, err := store.LoadEncryptedFile(data)
	if err != nil {
		return nil, sopsUserErr(fmt.Sprintf("failed to load encrypted %s data", sopsFormatToString[inputFormat]), err)
	}

	metadataKey, err := tree.Metadata.GetDataKeyWithKeyServices(d.keyServiceServer(), sops.DefaultDecryptionOrder)
	if err != nil {
		return nil, sopsUserErr("cannot get sops data key", err)
	}

	cipher := aes.NewCipher()

	// Comments are lost when the data is JSON (e.g. a resource after the
	// kustomize build), so SOPS can't tell which values were encrypted based
	// on the comment regexes. Decrypt the values that carry the SOPS envelope.
	if inputFormat == formats.Json &&
		(tree.Metadata.EncryptedCommentRegex != "" || tree.Metadata.UnencryptedCommentRegex != "") {
		if d.checkSopsMac {
			return nil, fmt.Errorf("failed to verify sops data integrity: not supported for data encrypted with comment regexes")
		}
		for _, branch := range tree.Branches {
			if err := decryptEnvelopedValues(branch, nil, metadataKey, cipher); err != nil {
				return nil, sopsUserErr("error decrypting sops tree", err)
			}
		}
		return emitPlainFile(tree.Branches, inputFormat, outputFormat)
	}

	mac, err := safeDecrypt(tree.Decrypt(metadataKey, cipher))
	if err != nil {
		return nil, sopsUserErr("error decrypting sops tree", err)
	}

	if d.checkSopsMac {
		// Compute the hash of the cleartext tree and compare it with
		// the one that was stored in the document. If they match,
		// integrity was preserved
		// Ref: github.com/getsops/sops/v3/decrypt/decrypt.go
		originalMac, err := safeDecrypt(cipher.Decrypt(
			tree.Metadata.MessageAuthenticationCode,
			metadataKey,
			tree.Metadata.LastModified.Format(time.RFC3339),
		))
		if err != nil {
			return nil, sopsUserErr("failed to verify sops data integrity", err)
		}
		if originalMac != mac {
			// If the file has an empty MAC, display "no MAC"
			if originalMac == "" {
				originalMac = "no MAC"
			}
			return nil, fmt.Errorf("failed to verify sops data integrity: expected mac '%s', got '%s'", originalMac, mac)
		}
	}

	return emitPlainFile(tree.Branches, inputFormat, outputFormat)
}

// emitPlainFile emits the decrypted tree branches in the output format.
func emitPlainFile(branches sops.TreeBranches, inputFormat, outputFormat formats.Format) ([]byte, error) {
	outputStore := common.StoreForFormat(outputFormat, config.NewStoresConfig())
	out, err := outputStore.EmitPlainFile(branches)
	if err != nil {
		return nil, sopsUserErr(fmt.Sprintf("failed to emit encrypted %s file as decrypted %s",
			sopsFormatToString[inputFormat], sopsFormatToString[outputFormat]), err)
	}
	return out, nil
}

// sopsEnvelopePrefix is the prefix of values encrypted by SOPS.
const sopsEnvelopePrefix = "ENC[AES256_GCM,"

// decryptEnvelopedValues walks the tree branch and decrypts in place the
// string values in the SOPS envelope format, leaving the other values as is.
// The key path is used as additional data, mirroring sops.Tree.Decrypt.
func decryptEnvelopedValues(branch sops.TreeBranch, path []string, key []byte, cipher sops.Cipher) error {
	for i, item := range branch {
		k, ok := item.Key.(string)
		if !ok {
			continue
		}
		v, err := decryptEnvelopedValue(item.Value, append(slices.Clone(path), k), key, cipher)
		if err != nil {
			return err
		}
		branch[i].Value = v
	}
	return nil
}

// decryptEnvelopedValue decrypts the value if it is in the SOPS envelope
// format, or walks it if it is a branch or a slice.
func decryptEnvelopedValue(in any, path []string, key []byte, cipher sops.Cipher) (any, error) {
	switch v := in.(type) {
	case string:
		if !strings.HasPrefix(v, sopsEnvelopePrefix) {
			return v, nil
		}
		out, err := safeDecrypt(cipher.Decrypt(v, key, strings.Join(path, ":")+":"))
		if err != nil {
			return nil, fmt.Errorf("could not decrypt value at '%s': %w", strings.Join(path, "."), err)
		}
		return out, nil
	case sops.TreeBranch:
		return v, decryptEnvelopedValues(v, path, key, cipher)
	case []any:
		for i := range v {
			out, err := decryptEnvelopedValue(v[i], path, key, cipher)
			if err != nil {
				return nil, err
			}
			v[i] = out
		}
		return v, nil
	default:
		return v, nil
	}
}

// DecryptSources attempts to decrypt all types.SecretArgs FileSources and
// EnvSources a Kustomization file in the directory at the provided path refers
// to, before walking recursively over all other resources it refers to.
// It ignores resource references which refer to absolute or relative paths
// outside the working directory of the decryptor, but returns any decryption
// error.
func (d *Decryptor) DecryptSources(path string) error {
	if d.cueExport.Spec.Decryption == nil || d.cueExport.Spec.Decryption.Provider != DecryptionProviderSOPS {
		return nil
	}

	return filepath.WalkDir(path, func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		format := formatForPath(p)
		if !entry.IsDir() && entry.Type().IsRegular() {
			if err := d.sopsDecryptFile(p, format, format); err != nil {
				return fmt.Errorf("failed to decrypt %s: %w", p, err)
			}
		}
		return nil
	})
}

// sopsDecryptFile attempts to decrypt the file at the given path using SOPS'
// store for the provided input format, and writes it back to the path using
// the store for the output format.
// Path must be absolute and a regular file, the file is not allowed to exceed
// the maxFileSize.
//
// NB: The method only does the simple checks described above and does not
// verify whether the path provided is inside the working directory. Boundary
// enforcement is expected to have been done by the caller.
func (d *Decryptor) sopsDecryptFile(path string, inputFormat, outputFormat formats.Format) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}

	if !fi.Mode().IsRegular() {
		return fmt.Errorf("cannot decrypt irregular file as it has file mode type bits set")
	}
	if fileSize := fi.Size(); d.maxFileSize > 0 && fileSize > d.maxFileSize {
		return fmt.Errorf("cannot decrypt file with size (%d bytes) exceeding limit (%d)", fileSize, d.maxFileSize)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	if !bytes.Contains(data, sopsFormatToMarkerBytes[inputFormat]) {
		return nil
	}

	out, err := d.SopsDecryptWithFormat(data, inputFormat, outputFormat)
	if err != nil {
		return err
	}
	err = os.WriteFile(path, out, 0o600)
	if err != nil {
		return fmt.Errorf("error writing sops decrypted %s data to %s file: %w",
			sopsFormatToString[inputFormat], sopsFormatToString[outputFormat], err)
	}
	return nil
}

// sopsEncryptWithFormat attempts to load a plain file using the store
// for the input format, gathers the data key for it from the key service,
// and then encrypt the file data with the retrieved data key.
// It returns the encrypted bytes in the provided output format, or an error.
func (d *Decryptor) sopsEncryptWithFormat(metadata sops.Metadata, data []byte, inputFormat, outputFormat formats.Format) ([]byte, error) {
	store := common.StoreForFormat(inputFormat, config.NewStoresConfig())

	branches, err := store.LoadPlainFile(data)
	if err != nil {
		return nil, err
	}

	tree := sops.Tree{
		Branches: branches,
		Metadata: metadata,
	}
	dataKey, errs := tree.GenerateDataKeyWithKeyServices(d.keyServiceServer())
	if len(errs) > 0 {
		return nil, sopsUserErr("could not generate data key", fmt.Errorf("%s", errs))
	}

	cipher := aes.NewCipher()
	unencryptedMac, err := tree.Encrypt(dataKey, cipher)
	if err != nil {
		return nil, sopsUserErr("error encrypting sops tree", err)
	}
	tree.Metadata.LastModified = time.Now().UTC()
	tree.Metadata.MessageAuthenticationCode, err = cipher.Encrypt(unencryptedMac, dataKey, tree.Metadata.LastModified.Format(time.RFC3339))
	if err != nil {
		return nil, sopsUserErr("cannot encrypt sops data tree", err)
	}

	outStore := common.StoreForFormat(outputFormat, config.NewStoresConfig())
	out, err := outStore.EmitEncryptedFile(tree)
	if err != nil {
		return nil, sopsUserErr("failed to emit sops encrypted file", err)
	}
	return out, nil
}

// keyServiceServer returns the SOPS (local) key service clients used to serve
// decryption requests. loadKeyServiceServer() is only configured on the first
// call.
func (d *Decryptor) keyServiceServer() []keyservice.KeyServiceClient {
	d.localServiceOnce.Do(func() {
		d.loadKeyServiceServer()
	})
	return d.keyServices
}

// loadKeyServiceServer loads the SOPS (local) key service clients used to
// serve decryption requests for the current set of Decryptor
// credentials.
func (d *Decryptor) loadKeyServiceServer() {
	serverOpts := []intkeyservice.ServerOption{
		intkeyservice.WithGnuPGHome(d.gnuPGHome),
		intkeyservice.WithVaultToken(d.vaultToken),
		intkeyservice.WithVaultK8sAuth{TokenFunc: d.vaultK8sAuth},
		intkeyservice.WithAgeIdentities(d.ageIdentities),
		intkeyservice.WithAWSCredentialsProvider{CredentialsProvider: d.awsCredentialsProvider},
		intkeyservice.WithAzureTokenCredential{TokenCredential: d.azureTokenCredential},
		intkeyservice.WithGCPTokenSource{TokenSource: d.gcpTokenSource},
	}
	server := intkeyservice.NewServer(serverOpts...)
	d.keyServices = append(make([]keyservice.KeyServiceClient, 0), keyservice.NewCustomLocalClient(server))
}

func sopsUserErr(msg string, err error) error {
	if userErr, ok := err.(sops.UserError); ok {
		err = errors.New(userErr.UserError())
	}
	return fmt.Errorf("%s: %w", msg, err)
}

func formatForPath(path string) formats.Format {
	switch {
	case strings.HasSuffix(path, corev1.DockerConfigJsonKey):
		return formats.Json
	default:
		return formats.FormatForPath(path)
	}
}

func detectFormatFromMarkerBytes(b []byte) formats.Format {
	for k, v := range sopsFormatToMarkerBytes {
		if bytes.Contains(b, v) {
			return k
		}
	}
	return unsupportedFormat
}

// safeDecrypt redacts secret values in sops error messages.
func safeDecrypt[T any](mac T, err error) (T, error) {
	const (
		prefix = "Input string "
		suffix = " does not match sops' data format"
	)

	if err == nil {
		return mac, nil
	}

	var zero T
	e := err.Error()

	// SOPS converts the decrypted value to the data type found in the
	// encrypted value, which is not authenticated. The conversion errors
	// of strconv and time contain the decrypted value.
	for _, marker := range []string{"strconv.", "parsing time "} {
		if before, _, ok := strings.Cut(e, marker); ok {
			return zero, errors.New(before + "failed to convert the decrypted value to its data type: <redacted>")
		}
	}

	var buf strings.Builder
	before, _, ok := strings.Cut(e, prefix)
	found0 := strings.Contains(e, suffix)

	if !ok || !found0 {
		return zero, err
	}

	buf.WriteString(before)
	buf.WriteString(prefix)
	buf.WriteString("<redacted>")
	buf.WriteString(suffix)

	return zero, errors.New(buf.String())
}
