# Test network refusal policy entirely offline with an isolated copy of
# package functions; mock only transfer responses and never contact GDELT.
library(gdeltResearch)
ns <- asNamespace("gdeltResearch")
e <- new.env(parent=parent.env(ns))
for (nm in ls(ns, all.names=TRUE)) {
  if (startsWith(nm, ".__")) next
  val <- get(nm,envir=ns,inherits=FALSE)
  if (is.function(val)&&identical(environment(val),ns))environment(val)<-e
  assign(nm,val,envir=e)
}
stopifnot(e$.http_blocked("cannot open URL: HTTP status was '429 Too Many Requests'"),
          e$.http_blocked("HTTP status was '403 Forbidden'"),
          e$.http_blocked("HTTP/2 401"),
          e$.http_blocked("HTTP response code said error"),
          !e$.http_blocked("HTTP 503 Service Unavailable"),
          !e$.http_blocked("https://example.invalid/4290 cannot resolve host"),
          e$.http_permanent("HTTP status was '404 Not Found'"))
state <- new.env(); state$calls <- 0L
e$.download_file <- function(url,path) {
  state$calls <- state$calls+1L
  for(p in path)writeBin(as.raw(c(1L,2L)),p)
  warning("HTTP status was '429 Too Many Requests'")
  stop("download failed")
}
f <- tempfile()
err <- tryCatch(e$.download("https://example.invalid",f,retries=3),error=identity)
stopifnot(inherits(err,"gdelt_network_stop"),state$calls==1L,!file.exists(f))
f <- c(tempfile(),tempfile())
g <- data.frame(url=c("https://example.invalid/a","https://example.invalid/b"),
                bytes=c(2,2),md5=rep("0123456789abcdef0123456789abcdef",2))
err <- tryCatch(e$.download_batch(g,f,retries=3,timeout=10),error=identity)
stopifnot(inherits(err,"gdelt_network_stop"),state$calls==2L,!any(file.exists(f)))
# Non-retryable 4xx responses should not invoke a transport retry.
e$.download_file <- function(url,path) {
  state$calls <- state$calls+1L
  warning("HTTP status was '404 Not Found'")
  stop("not found")
}
f <- tempfile()
err <- tryCatch(e$.download("https://example.invalid",f,retries=3),error=identity)
stopifnot(inherits(err,"error"),!inherits(err,"gdelt_network_stop"),state$calls==3L)
# A valid two-day planned input should stop after its first blocked transfer,
# even with continue_on_error, rather than trying the second day.
g <- e$.parse_index(c(
  "100 0123456789abcdef0123456789abcdef https://data.gdeltproject.org/gdeltv2/20250101000000.gkg.csv.zip",
  "100 0123456789abcdef0123456789abcdef https://data.gdeltproject.org/gdeltv2/20250102000000.gkg.csv.zip"),"eng")
e$.download_file <- function(url,path) {
  state$calls <- state$calls+1L
  warning("HTTP status was '429 Too Many Requests'")
  stop("too many requests")
}
d <- tempfile()
err <- tryCatch(e$gdelt_search_multi("2025-01-01","2025-01-02",queries=list(all=list()),
  catalog=g,streams="eng",output_dir=d,continue_on_error=TRUE,workers=1L,
  delay=0,progress=FALSE),error=identity)
stopifnot(inherits(err,"gdelt_network_stop"),state$calls==4L)
unlink(d,recursive=TRUE)
d <- tempfile()
err <- tryCatch(e$gdelt_search("2025-01-01","2025-01-02",catalog=g,
  streams="eng",output_dir=d,continue_on_error=TRUE,workers=1L,delay=0),
  error=identity)
stopifnot(inherits(err,"gdelt_network_stop"),state$calls==5L)
unlink(d,recursive=TRUE)
# Check DuckDB's configured limit and absence of implicit extension downloads.
if(requireNamespace("DBI",quietly=TRUE)&&requireNamespace("duckdb",quietly=TRUE)&&
   utils::packageVersion("duckdb") >= "2.0.1"){
  c <- e$.lake_conn("512MB",2L)
  settings <- DBI::dbGetQuery(c,"SELECT name,value FROM duckdb_settings()")
  values <- setNames(settings$value,settings$name)
  stopifnot(values[["threads"]]=="2",values[["autoinstall_known_extensions"]]=="false",
            values[["autoload_known_extensions"]]=="false")
  DBI::dbDisconnect(c,shutdown=TRUE)
  d <- tempfile()
  err <- tryCatch(e$gdelt_lake_build("2025-01-01","2025-01-02",catalog=g,
    streams="eng",lake_dir=d,continue_on_error=TRUE,workers=1L),error=identity)
  stopifnot(inherits(err,"gdelt_network_stop"),state$calls==6L)
  unlink(d,recursive=TRUE)
}
cat("PASS offline: detectable access refusals and rate limits stop without retry; no automatic DuckDB extension downloads.\n")
