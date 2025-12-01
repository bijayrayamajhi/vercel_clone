#!/bin/bash
set -e  # exit immediately if a command fails

echo "Cloning repository: $GIT_REPOSITORY_URL"
git clone "$GIT_REPOSITORY_URL" /home/app/output

echo "Running build and upload..."
exec node /home/app/script.js
