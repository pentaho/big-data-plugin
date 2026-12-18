/*! ******************************************************************************
 *
 * Pentaho
 *
 * Copyright (C) 2026 by Pentaho Canada Inc. : http://www.pentaho.com
 *
 * Use of this software is governed by the Business Source License included
 * in the LICENSE.TXT file.
 *
 * Change Date: 2030-06-15
 ******************************************************************************/

package org.pentaho.s3.vfs.client;

import org.pentaho.amazon.s3.S3Details;
import org.pentaho.amazon.s3.S3Util;
import org.pentaho.di.core.encryption.Encr;
import org.pentaho.s3.vfs.S3FileSystemConfigBuilder;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;

public class S3Options {

  private final BaseS3Options base;
  // not final as it can be overridden by legacy url creds
  private Optional<AuthKeys> authKeys;
  private final Optional<CredentialsFile> credFileAuth;
  private final Optional<TrustStore> trustStoreFile;
  private final Optional<KeyStore> keyStoreFile;

  private S3Options( Optional<AuthKeys> authKeys,
                     Optional<CredentialsFile> credFileAuth,
                     BaseS3Options base,
                     Optional<TrustStore> trustStoreFile,
                     Optional<KeyStore> keyStoreFile ) {
    this.authKeys = authKeys;
    this.credFileAuth = credFileAuth;
    this.base = base;
    this.trustStoreFile = trustStoreFile;
    this.keyStoreFile = keyStoreFile;
  }

  public static S3Options from( S3FileSystemConfigBuilder opts ) {
    return new S3Options(
      AuthKeys.from( opts ),
      CredentialsFile.from( opts ),
      BaseS3Options.from( opts ),
      TrustStore.from( opts ),
      KeyStore.from( opts ) );
  }

  public static S3Options from( Map<String, String> opts ) {
    return new S3Options(
      AuthKeys.from( opts ),
      CredentialsFile.from( opts ),
      BaseS3Options.from( opts ),
      TrustStore.from( opts ),
      KeyStore.from( opts ) );
  }

  public Optional<AuthKeys> authKeys() {
    return authKeys;
  }

  public Optional<CredentialsFile> credFileAuth() {
    return credFileAuth;
  }

  public BaseS3Options base() {
    return base;
  }

  public Optional<TrustStore> trustStore() {
    return trustStoreFile;
  }

  public Optional<KeyStore> keyStore() {
    return keyStoreFile;
  }

  public void setAuthKeys( AuthKeys keys ) {
    this.authKeys = Optional.of( keys );
  }

  public static final class AuthKeys {
    private final String accessKey;
    private final String secretKey;
    private final String sessionToken;

    public AuthKeys( String accessKey, String secretKey, String sessionToken ) {
      this.accessKey = accessKey;
      this.secretKey = secretKey;
      this.sessionToken = sessionToken;
    }

    public AuthKeys( S3Util.S3Keys keys ) {
      this( keys.getAccessKey(), keys.getSecretKey(), null );
    }

    public String accessKey() {
      return accessKey;
    }

    public String secretKey() {
      return secretKey;
    }

    public String sessionToken() {
      return sessionToken;
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( !( o instanceof AuthKeys ) ) {
        return false;
      }
      AuthKeys other = (AuthKeys) o;
      return Objects.equals( accessKey, other.accessKey )
        && Objects.equals( secretKey, other.secretKey )
        && Objects.equals( sessionToken, other.sessionToken );
    }

    @Override
    public int hashCode() {
      return Objects.hash( accessKey, secretKey, sessionToken );
    }

    @Override
    public String toString() {
      return "AuthKeys[accessKey=" + accessKey + ", secretKey=" + secretKey + ", sessionToken=" + sessionToken + "]";
    }

    static Optional<AuthKeys> from( Map<String, String> props ) {
      String accessKey = Encr.decryptPasswordOptionallyEncrypted( props.get( S3Details.PROP_ACCESS_KEY ) );
      String secretKey = Encr.decryptPasswordOptionallyEncrypted( props.get( S3Details.PROP_SECRET_KEY ) );
      String sessionToken = Encr.decryptPasswordOptionallyEncrypted( props.get( S3Details.PROP_SESSION_TOKEN ) );
      return maybeAuth( accessKey, secretKey, sessionToken );
    }

    static Optional<AuthKeys> from( S3FileSystemConfigBuilder configBuilder ) {
      String accessKey = configBuilder.getAccessKey();
      String secretKey = configBuilder.getSecretKey();
      String sessionToken = configBuilder.getSessionToken();
      return maybeAuth( accessKey, secretKey, sessionToken );
    }

    static Optional<AuthKeys> maybeAuth( String accessKey, String secretKey, String sessionToken ) {
      if ( StringUtils.isNoneEmpty( accessKey, secretKey ) ) {
        return Optional.of( new AuthKeys( accessKey, secretKey, StringUtils.isEmpty( sessionToken ) ? null :
          sessionToken ) );
      }
      return Optional.empty();
    }
  }

  public static final class CredentialsFile {
    private final String credentialsFile;
    private final String profileName;

    public CredentialsFile( String credentialsFile, String profileName ) {
      this.credentialsFile = credentialsFile;
      this.profileName = profileName;
    }

    public String credentialsFile() {
      return credentialsFile;
    }

    public String profileName() {
      return profileName;
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( !( o instanceof CredentialsFile ) ) {
        return false;
      }
      CredentialsFile other = (CredentialsFile) o;
      return Objects.equals( credentialsFile, other.credentialsFile )
        && Objects.equals( profileName, other.profileName );
    }

    @Override
    public int hashCode() {
      return Objects.hash( credentialsFile, profileName );
    }

    @Override
    public String toString() {
      return "CredentialsFile[credentialsFile=" + credentialsFile + ", profileName=" + profileName + "]";
    }

    static Optional<CredentialsFile> from( S3FileSystemConfigBuilder cfg ) {
      var credentialsFilePath = cfg.getCredentialsFile();
      var profileName = cfg.getProfileName();
      return StringUtils.isEmpty( credentialsFilePath ) ? Optional.empty() : Optional.of( new CredentialsFile(
        credentialsFilePath, profileName ) );
    }

    static Optional<CredentialsFile> from( Map<String, String> opts ) {
      var credentialsFilePath = opts.get( S3Details.PROP_CREDENTIALS_FILE_PATH );
      var profileName = opts.get( S3Details.PROP_PROFILE_NAME );
      return StringUtils.isEmpty( credentialsFilePath ) ? Optional.empty() : Optional.of( new CredentialsFile(
        credentialsFilePath, profileName ) );
    }

  }

  public static final class BaseS3Options {
    private final String endpoint;
    private final Optional<String> region;
    private final boolean pathStyleAccess;

    public BaseS3Options( String endpoint, Optional<String> region, boolean pathStyleAccess ) {
      this.endpoint = endpoint;
      this.region = region;
      this.pathStyleAccess = pathStyleAccess;
    }

    public String endpoint() {
      return endpoint;
    }

    public Optional<String> region() {
      return region;
    }

    public boolean pathStyleAccess() {
      return pathStyleAccess;
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( !( o instanceof BaseS3Options ) ) {
        return false;
      }
      BaseS3Options other = (BaseS3Options) o;
      return pathStyleAccess == other.pathStyleAccess
        && Objects.equals( endpoint, other.endpoint )
        && Objects.equals( region, other.region );
    }

    @Override
    public int hashCode() {
      return Objects.hash( endpoint, region, pathStyleAccess );
    }

    @Override
    public String toString() {
      return "BaseS3Options[endpoint=" + endpoint + ", region=" + region + ", pathStyleAccess=" + pathStyleAccess + "]";
    }

    static BaseS3Options from( S3FileSystemConfigBuilder opts ) {
      return new BaseS3Options(
        opts.getEndpoint(),
        getRegion( opts.getRegion() ),
        getPathStyleAccess( opts.getPathStyleAccess() ) );
    }

    static BaseS3Options from( Map<String, String> props ) {
      return new BaseS3Options(
        props.get( S3Details.PROP_ENDPOINT ),
        getRegion( props.get( S3Details.PROP_REGION ) ),
        getPathStyleAccess( props.get( S3Details.PROP_PATHSTYLE_ACCESS ) ) );
    }

    private static Optional<String> getRegion( String val ) {
      if ( StringUtils.isBlank( val ) ) {
        return Optional.empty();
      }
      return Optional.of( val );
    }

    private static boolean getPathStyleAccess( String val ) {
      return Optional.ofNullable( val ).map( Boolean::parseBoolean ).orElse( true );
    }
  }


  public static final class TrustStore {
    private final String filePath;
    private final String pass;
    private final boolean trustAll;

    public TrustStore( String filePath, String pass, boolean trustAll ) {
      this.filePath = filePath;
      this.pass = pass;
      this.trustAll = trustAll;
    }

    public String filePath() {
      return filePath;
    }

    public String pass() {
      return pass;
    }

    public boolean trustAll() {
      return trustAll;
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( !( o instanceof TrustStore ) ) {
        return false;
      }
      TrustStore other = (TrustStore) o;
      return trustAll == other.trustAll
        && Objects.equals( filePath, other.filePath )
        && Objects.equals( pass, other.pass );
    }

    @Override
    public int hashCode() {
      return Objects.hash( filePath, pass, trustAll );
    }

    @Override
    public String toString() {
      return "TrustStore[filePath=" + filePath + ", pass=" + pass + ", trustAll=" + trustAll + "]";
    }

    static Optional<TrustStore> from( S3FileSystemConfigBuilder cfg ) {
      var filePath = cfg.getTrustStoreFilePath();
      var pass = cfg.getTrustStorePassword();
      var trustAll = Boolean.parseBoolean( cfg.getTrustAll() );
      return maybeTrustStore( filePath, pass, trustAll );
    }

    static Optional<TrustStore> from( Map<String, String> opts ) {
      var filePath = opts.get( S3Details.PROP_TRUST_STORE_FILE_PATH );
      var pass = Encr.decryptPassword( opts.get( S3Details.PROP_TRUST_STORE_PASSWORD ) );
      var trustAll = Boolean.parseBoolean( opts.get( S3Details.PROP_TRUST_ALL ) );
      return maybeTrustStore( filePath, pass, trustAll );
    }

    private static Optional<TrustStore> maybeTrustStore( String filePath, String pass, boolean trustAll ) {
      if ( StringUtils.isEmpty( pass ) ) {
        pass = null;
      }
      return StringUtils.isBlank( filePath ) && !trustAll
        ? Optional.empty()
        : Optional.of( new TrustStore( filePath, pass, trustAll ) );
    }
  }

  public static final class KeyStore {
    private final String filePath;
    private final String password;

    public KeyStore( String filePath, String password ) {
      this.filePath = filePath;
      this.password = password;
    }

    public String filePath() {
      return filePath;
    }

    public String password() {
      return password;
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( !( o instanceof KeyStore ) ) {
        return false;
      }
      KeyStore other = (KeyStore) o;
      return Objects.equals( filePath, other.filePath )
        && Objects.equals( password, other.password );
    }

    @Override
    public int hashCode() {
      return Objects.hash( filePath, password );
    }

    @Override
    public String toString() {
      return "KeyStore[filePath=" + filePath + ", password=" + password + "]";
    }

    static Optional<KeyStore> from( S3FileSystemConfigBuilder cfg ) {
      var filePath = cfg.getKeyStoreFilePath();
      var password = cfg.getKeyStorePassword();
      return maybeKeyStore( filePath, password );
    }

    static Optional<KeyStore> from( Map<String, String> opts ) {
      var filePath = opts.get( S3Details.PROP_KEY_STORE_FILE_PATH );
      var password = Encr.decryptPassword( opts.get( S3Details.PROP_KEY_STORE_PASSWORD ) );
      return maybeKeyStore( filePath, password );
    }

    private static Optional<KeyStore> maybeKeyStore( String filePath, String password ) {
      if ( StringUtils.isEmpty( password ) ) {
        password = null;
      }
      return StringUtils.isBlank( filePath )
        ? Optional.empty()
        : Optional.of( new KeyStore( filePath, password ) );
    }
  }
}
