# Creates or updates the Cloud Scheduler jobs that start the GitHub workflows on time.
# Run it again to replace the GitHub token. The token needs only "Actions: Read and write" on this repo.
param(
    [ValidateSet("bookings", "payments-recheck", "properties")]
    [string[]]$Job = @("bookings", "payments-recheck", "properties"),
    [securestring]$Token = (Read-Host "GitHub token" -AsSecureString)
)
$ErrorActionPreference = "Stop"

$schedules = @{ # Cairo time
    "bookings"         = "17 * * * *" # hourly
    "payments-recheck" = "7 2 * * *"  # nightly
    "properties"       = "17 6 * * *" # daily
}
$parent = "projects/cloud-data-pipeline-projects/locations/europe-west1"
$api = "https://cloudscheduler.googleapis.com/v1"
$githubToken = [Net.NetworkCredential]::new("", $Token).Password.Trim()
if (-not $githubToken) { throw "No GitHub token given." }
$google = @{ Authorization = "Bearer $(gcloud auth print-access-token)" }

foreach ($name in $Job) {
    $body = @{
        name            = "$parent/jobs/$name"
        description     = "Starts the $name workflow on GitHub"
        schedule        = $schedules[$name]
        timeZone        = "Africa/Cairo"
        attemptDeadline = "30s"
        retryConfig     = @{ retryCount = 3; minBackoffDuration = "30s" }
        httpTarget      = @{
            uri        = "https://api.github.com/repos/Thaqb/Enterprise-Data-Warehouse/actions/workflows/$name.yml/dispatches"
            httpMethod = "POST"
            headers    = @{
                Authorization  = "Bearer $githubToken"
                Accept         = "application/vnd.github+json"
                "Content-Type" = "application/json"
            }
            body       = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes('{"ref":"main"}'))
        }
    } | ConvertTo-Json -Depth 5

    $request = @{ Headers = $google; ContentType = "application/json"; Body = $body }
    try {
        $result = Invoke-RestMethod @request -Method Post -Uri "$api/$parent/jobs"
    } catch {
        if ([int]$_.Exception.Response.StatusCode -ne 409) { throw } # 409: the job already exists
        $result = Invoke-RestMethod @request -Method Patch -Uri "$api/$parent/jobs/$name"
    }
    "$name - $($result.schedule) $($result.timeZone) - $($result.state)"
}
