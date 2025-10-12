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

from flask import Blueprint
from app_utils import *
import logging
from services.v1.video.crop_and_center import crop_and_center_video
from services.authentication import authenticate

v1_video_crop_and_center_bp = Blueprint('v1_video_crop_and_center', __name__)
logger = logging.getLogger(__name__)

@v1_video_crop_and_center_bp.route('/v1/video/crop-and-center', methods=['POST'])
@authenticate
@validate_payload({
    "type": "object",
    "properties": {
        "video_url": {"type": "string", "format": "uri"},
        "crop_amount": {"type": "integer", "minimum": 100, "maximum": 1000},
        "video_codec": {"type": "string"},
        "video_preset": {"type": "string"},
        "video_crf": {"type": "number", "minimum": 0, "maximum": 51},
        "audio_codec": {"type": "string"},
        "webhook_url": {"type": "string", "format": "uri"},
        "id": {"type": "string"}
    },
    "required": ["video_url"],
    "additionalProperties": False
})
@queue_task_wrapper(bypass_queue=False)
def video_crop_and_center(job_id, data):
    """Crop video from bottom and center on black background with cinematic letterbox effect."""
    video_url = data['video_url']
    crop_amount = data.get('crop_amount', 400)

    # Extract encoding settings with defaults
    video_codec = data.get('video_codec', 'libx264')
    video_preset = data.get('video_preset', 'medium')
    video_crf = data.get('video_crf', 23)
    audio_codec = data.get('audio_codec', 'copy')

    logger.info(f"Job {job_id}: Received crop-and-center request for {video_url}")
    logger.info(f"Job {job_id}: Crop amount: {crop_amount}px from bottom")

    try:
        # Process the video file and get local file paths
        output_filename, input_filename = crop_and_center_video(
            video_url=video_url,
            job_id=job_id,
            crop_amount=crop_amount,
            video_codec=video_codec,
            video_preset=video_preset,
            video_crf=video_crf,
            audio_codec=audio_codec
        )

        # Upload the processed file to cloud storage
        from services.cloud_storage import upload_file
        cloud_url = upload_file(output_filename)
        logger.info(f"Job {job_id}: Uploaded output to cloud: {cloud_url}")

        # Clean up temporary files
        import os
        os.remove(input_filename)
        os.remove(output_filename)
        logger.info(f"Job {job_id}: Removed temporary files")

        logger.info(f"Job {job_id}: Crop-and-center completed successfully")
        return cloud_url, "/v1/video/crop-and-center", 200

    except Exception as e:
        logger.error(f"Job {job_id}: Error during crop-and-center process - {str(e)}")
        return str(e), "/v1/video/crop-and-center", 500
f