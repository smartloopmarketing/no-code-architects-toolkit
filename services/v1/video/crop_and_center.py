# Copyright (c) 2025 Stephen G. Pope
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation; either version 2 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License along
# with this program; if not, write to the Free Software Foundation, Inc.,
# 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

import os
import logging
import subprocess
from services.file_management import download_file
from config import LOCAL_STORAGE_PATH

logger = logging.getLogger(__name__)


def crop_and_center_video(
    video_url: str,
    job_id: str,
    crop_amount: int = 600,
    video_codec: str = "libx264",
    video_preset: str = "medium",
    video_crf: int = 23,
    audio_codec: str = "copy"
):
    """
    Crop video from bottom and center on black background with cinematic letterbox effect.
    Perfect for removing hardcoded captions while maintaining original dimensions.

    Args:
        video_url: URL of the input video
        job_id: Job identifier
        crop_amount: Pixels to crop from bottom (default 600px for caption area)
        video_codec: Video codec for encoding
        video_preset: Encoding preset
        video_crf: Constant Rate Factor for quality
        audio_codec: Audio codec (default "copy" to avoid re-encoding)

    Returns:
        Tuple of (output_filename, input_filename)
    """
    logger.info(f"Job {job_id}: Cropping and centering video from {video_url}")

    # Download video
    input_filename = download_file(video_url, os.path.join(LOCAL_STORAGE_PATH, f"{job_id}_input"))
    logger.info(f"Job {job_id}: Downloaded video to {input_filename}")

    # Generate output filename
    _, ext = os.path.splitext(input_filename)
    output_filename = os.path.join(LOCAL_STORAGE_PATH, f"{job_id}_cropped_centered{ext}")

    try:
        # Get video dimensions
        probe_cmd = [
            'ffprobe',
            '-v', 'error',
            '-select_streams', 'v:0',
            '-show_entries', 'stream=width,height',
            '-of', 'csv=p=0',
            input_filename
        ]

        result = subprocess.run(probe_cmd, capture_output=True, text=True, check=True)
        video_width, video_height = map(int, result.stdout.strip().split(','))
        logger.info(f"Job {job_id}: Original video dimensions: {video_width}x{video_height}")

        # Calculate new height after cropping
        crop_height = video_height - crop_amount

        # Build FFmpeg command: crop from bottom, then pad back to original size with black background
        ffmpeg_cmd = [
            'ffmpeg',
            '-i', input_filename,
            '-vf', f'crop={video_width}:{crop_height}:0:0,pad={video_width}:{video_height}:(ow-iw)/2:(oh-ih)/2:color=black',
            '-c:v', video_codec,
            '-preset', video_preset,
            '-crf', str(video_crf),
            '-c:a', audio_codec,
            '-y',
            output_filename
        ]

        logger.info(f"Job {job_id}: Cropping {crop_amount}px from bottom and centering on black background")

        # Execute FFmpeg
        subprocess.run(ffmpeg_cmd, capture_output=True, text=True, check=True)

        logger.info(f"Job {job_id}: Successfully cropped and centered video")
        logger.info(f"Job {job_id}: Output saved to {output_filename}")

        return output_filename, input_filename

    except subprocess.CalledProcessError as e:
        logger.error(f"Job {job_id}: FFmpeg error - {e.stderr}")
        raise Exception(f"Failed to crop and center video: {e.stderr}")
    except Exception as e:
        logger.error(f"Job {job_id}: Error - {str(e)}")
        raise
