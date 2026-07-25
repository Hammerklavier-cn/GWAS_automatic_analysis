use super::errors;
use std::path::Path;

/// Validate the input file using only filesystem metadata — the file content is
/// never read here, so this check stays constant-cost regardless of file size.
pub fn validate_input_file(filepath: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if filepath.is_dir() {
        return Err(Box::new(errors::Error::FileIsDir(filepath.to_path_buf())));
    }

    let metadata = std::fs::metadata(filepath)?;
    if metadata.len() == 0 {
        return Err(Box::new(errors::Error::FileIsEmpty));
    }

    Ok(())
}
