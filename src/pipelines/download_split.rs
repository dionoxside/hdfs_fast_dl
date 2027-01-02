use super::{download::DownloadRequest, download_zip};
use crate::{archive::row_splitter::RowSplit, core::error::Result};
pub(crate) async fn run_row_split_pipeline(
    request: DownloadRequest,
    split: RowSplit,
) -> Result<usize> {
    Ok(download_zip::run(request, Some(split)).await?.1)
}
