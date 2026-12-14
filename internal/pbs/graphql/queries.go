package graphql

import _ "embed"

//go:embed queries/submit_job.graphql
var submitQuery string

//go:embed queries/get_job.graphql
var getQuery string

//go:embed queries/list_jobs.graphql
var listQuery string

//go:embed queries/delete_job.graphql
var deleteQuery string
