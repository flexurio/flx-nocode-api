use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Key, Nonce,
};
use argon2::{
    password_hash::{phc::PasswordHash, PasswordHasher, PasswordVerifier},
    Argon2,
};
use base64::Engine;
use rand::RngExt;
use sha2::{Digest, Sha256};

fn cipher_for(key: &str) -> Result<Aes256Gcm, String> {
    // Hash kunci sembarang panjang jadi 32 byte dengan SHA-256
    let key_hash = Sha256::digest(key.as_bytes());
    let gcm_key = Key::<Aes256Gcm>::try_from(key_hash.as_slice()).map_err(|_| "invalid key length".to_string())?;
    Ok(Aes256Gcm::new(&gcm_key))
}

/// Encrypt with AES-256-GCM: base64 of a random 12-byte nonce followed by the ciphertext.
pub fn encrypt(key: &str, plaintext: &str) -> Result<String, String> {
    let mut iv = [0u8; 12];
    rand::rng().fill(&mut iv);
    let nonce = Nonce::try_from(iv.as_slice()).map_err(|_| "invalid nonce length".to_string())?;
    let ciphertext =
        cipher_for(key)?.encrypt(&nonce, plaintext.as_bytes()).map_err(|e| format!("encryption failed: {}", e))?;
    let mut data = iv.to_vec();
    data.extend_from_slice(&ciphertext);
    Ok(base64::engine::general_purpose::STANDARD.encode(data))
}

/// Reverse of [`encrypt`]. `Err` when the text was not produced by `encrypt` with
/// this key: GCM authenticates the content, so there are no false positives.
pub fn decrypt(key: &str, encrypted: &str) -> Result<String, String> {
    let data = base64::engine::general_purpose::STANDARD
        .decode(encrypted.as_bytes())
        .map_err(|_| "not a base64 text".to_string())?;
    if data.len() < 12 {
        return Err("encrypted data is too short".to_string());
    }
    let (iv, ciphertext) = data.split_at(12);
    let nonce = Nonce::try_from(iv).map_err(|_| "invalid nonce length".to_string())?;
    let plain = cipher_for(key)?.decrypt(&nonce, ciphertext).map_err(|_| "decryption failed".to_string())?;
    String::from_utf8(plain).map_err(|_| "decrypted data is not text".to_string())
}

/// Keys that were in use before `ENCRYPT_KEY` (`ENCRYPT_KEY_PREVIOUS`, comma-separated).
static PREVIOUS_KEYS: once_cell::sync::Lazy<Vec<String>> = once_cell::sync::Lazy::new(|| {
    let keys = std::env::var("ENCRYPT_KEY_PREVIOUS").unwrap_or_default();
    keys.split(',').map(str::trim).filter(|k| !k.is_empty()).map(str::to_string).collect()
});

/// [`decrypt`] with the current key or one from before it.
pub fn decrypt_any(key: &str, encrypted: &str) -> Result<String, String> {
    decrypt_with(key, &PREVIOUS_KEYS, encrypted)
}

fn decrypt_with(key: &str, previous: &[String], encrypted: &str) -> Result<String, String> {
    decrypt(key, encrypted).or_else(|e| previous.iter().find_map(|k| decrypt(k, encrypted).ok()).ok_or(e))
}

/// Stored form of a value written to an `encrypt: true` column.
///
/// A value that already is ciphertext of this key (a client sending back what it
/// read) is kept. `flx_users.password` is a credential: it is hashed, never
/// stored reversibly.
pub fn protect_column(key: &str, table: &str, column: &str, value: &str) -> Result<String, String> {
    if value.is_empty() {
        return Ok(String::new());
    }
    // Ciphertext of this key: a client writing back what it read (also legacy passwords).
    if decrypt(key, value).is_ok() {
        return Ok(value.to_string());
    }
    // Ciphertext of an earlier key moves to the current one.
    if let Ok(plain) = decrypt_any(key, value) {
        return encrypt(key, &plain);
    }
    if table == "flx_users" && column == "password" {
        if is_argon2_hash(value) {
            return Ok(value.to_string());
        }
        let hash = hash_password(value);
        return if hash.is_empty() { Err("password hashing failed".into()) } else { Ok(hash) };
    }
    encrypt(key, value)
}

/// Hash sebuah password plaintext dengan Argon2id (one-way, salt acak per-hash).
///
/// Gunakan ini untuk kredensial autentikasi (mis. kolom `flx_users.password`).
/// Berbeda dengan [`encrypt`] yang reversible (untuk kolom PII yang harus bisa
/// dibaca kembali), hash password TIDAK dapat didekripsi — verifikasi dilakukan
/// dengan [`verify_password`]. Mengembalikan string PHC (`$argon2id$...`).
/// String kosong dikembalikan bila hashing gagal (caller harus memperlakukan
/// nilai kosong sebagai kegagalan, bukan sebagai hash valid).
pub fn hash_password(plaintext: &str) -> String {
    match Argon2::default().hash_password(plaintext.as_bytes()) {
        Ok(hash) => hash.to_string(),
        Err(e) => {
            eprintln!("Password hashing failed: {}", e);
            String::new()
        }
    }
}

/// Verifikasi password plaintext terhadap hash PHC Argon2 (constant-time).
/// Mengembalikan `false` bila hash tidak valid/tidak cocok.
pub fn verify_password(plaintext: &str, phc_hash: &str) -> bool {
    match PasswordHash::new(phc_hash) {
        Ok(parsed) => Argon2::default()
            .verify_password(plaintext.as_bytes(), &parsed)
            .is_ok(),
        Err(_) => false,
    }
}

/// Varian non-blocking dari [`hash_password`]: Argon2 memakai CPU 50-200 ms,
/// jadi dijalankan di thread pool blocking agar worker actix tetap melayani
/// koneksi lain.
pub async fn hash_password_async(plaintext: String) -> String {
    tokio::task::spawn_blocking(move || hash_password(&plaintext))
        .await
        .unwrap_or_default()
}

/// Varian non-blocking dari [`verify_password`] (lihat [`hash_password_async`]).
pub async fn verify_password_async(plaintext: String, phc_hash: String) -> bool {
    tokio::task::spawn_blocking(move || verify_password(&plaintext, &phc_hash))
        .await
        .unwrap_or(false)
}

/// True bila string tampak sebagai hash Argon2 PHC (mis. `$argon2id$...`).
/// Dipakai untuk membedakan kredensial yang sudah di-hash dari format lama
/// (AES terenkripsi) demi migrasi mulus saat login.
pub fn is_argon2_hash(s: &str) -> bool {
    s.starts_with("$argon2")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for text in ["Hello, World!", "", "ünïcödé"] {
            assert_eq!(decrypt("k", &encrypt("k", text).unwrap()).unwrap(), text);
        }
        assert_ne!(encrypt("k", "x").unwrap(), encrypt("k", "x").unwrap());
    }

    #[test]
    fn foreign_text_is_an_error_not_a_message() {
        assert!(decrypt("other", &encrypt("k", "secret").unwrap()).is_err());
        assert!(decrypt("k", "%%%").is_err());
        assert!(decrypt("k", "AAAA").is_err());
    }

    #[test]
    fn earlier_keys_still_read() {
        let old = encrypt("old", "secret").unwrap();
        assert_eq!(decrypt_with("new", &["older".into(), "old".into()], &old).unwrap(), "secret");
        assert!(decrypt_with("new", &[], &old).is_err());
    }

    #[test]
    fn base64_looking_values_are_encrypted_and_ciphertext_is_kept() {
        // 16 digits (NIK, card number) are valid base64.
        for v in ["3174012345678901", "abcdefghijkl", "x"] {
            let stored = protect_column("k", "employee", "nik", v).unwrap();
            assert_ne!(stored, v);
            assert_eq!(decrypt("k", &stored).unwrap(), v);
            assert_eq!(protect_column("k", "employee", "nik", &stored).unwrap(), stored);
        }
        assert_eq!(protect_column("k", "employee", "nik", "").unwrap(), "");
    }

    #[test]
    fn user_password_is_hashed() {
        let h = protect_column("k", "flx_users", "password", "s3cret").unwrap();
        assert!(verify_password("s3cret", &h));
        assert_eq!(protect_column("k", "flx_users", "password", &h).unwrap(), h);
    }

    // --- password hashing (Argon2) ---

    #[test]
    fn test_hash_password_verifies() {
        let hash = hash_password("s3cr3t-pass");
        assert!(is_argon2_hash(&hash), "hash should be PHC argon2 format");
        assert!(verify_password("s3cr3t-pass", &hash));
        assert!(!verify_password("wrong-pass", &hash));
    }

    #[test]
    fn test_hash_password_uses_random_salt() {
        let h1 = hash_password("same");
        let h2 = hash_password("same");
        assert_ne!(h1, h2, "random salt should yield different hashes");
        assert!(verify_password("same", &h1));
        assert!(verify_password("same", &h2));
    }

    #[test]
    fn test_verify_password_rejects_non_hash() {
        // Legacy AES ciphertext / arbitrary string must not be accepted as a valid hash.
        assert!(!verify_password("anything", "not-a-phc-hash"));
        assert!(!verify_password("anything", ""));
    }

    #[test]
    fn test_is_argon2_hash_discriminates_from_aes() {
        let aes = encrypt("k", "data").unwrap();
        assert!(!is_argon2_hash(&aes), "AES base64 must not look like an argon2 hash");
        assert!(is_argon2_hash(&hash_password("x")));
    }
}
