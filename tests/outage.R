# Synthetic outage test: use a private copy of package functions and
# substitute only HTTP transfers with local checksum-verified fixture copies.
# No network or third-party data is used. This does not mutate any namespace.
library(gdeltResearch)
ns <- asNamespace("gdeltResearch")
e <- new.env(parent=parent.env(ns))
for (nm in ls(ns, all.names=TRUE)) {
  if (startsWith(nm, ".__")) next
  val <- get(nm, envir=ns, inherits=FALSE)
  if (is.function(val) && identical(environment(val), ns)) environment(val) <- e
  assign(nm, val, envir=e)
}
stopifnot(identical(environment(gdelt_search),ns))
fixture_dir <- tempfile("outage-fixture-")
dir.create(fixture_dir)
utils::unzip(file.path("fixtures","outage.zip"),exdir=fixture_dir)

g <- e$.parse_index(readLines(file.path(fixture_dir,"manifest.txt")),"eng")
stopifnot(nrow(g)==351L,length(readLines(file.path(fixture_dir,"absent_slots.txt")))==1665L)
state <- new.env(); state$fail <- TRUE; state$downloads <- character()
e$.download_batch <- function(g,paths,retries,timeout) {
  # interruption occurs after several earlier hour batches were processed
  if(state$fail && any(g$name=="20250702060000.gkg.csv.zip"))
    stop("Simulated unavailable listed source, 2025-07-02 06:00 UTC")
  stopifnot(all(mapply(function(src,dst) file.copy(src,dst,overwrite=TRUE),file.path(fixture_dir,"fixtures",g$name),paths)),
            all(file.info(paths)$size==g$bytes),
            all(unname(tools::md5sum(paths))==g$md5))
  state$downloads <- c(state$downloads,g$name)
  invisible(paths)
}
args<-list(from="2025-06-13",to="2025-07-03",table="gkg",terms=c("Sample Harbor","Example Researcher"),fields=c("V2Persons","V2Organizations"),mode="all",columns=c("GKGRECORDID","DATE","DocumentIdentifier","V2Persons","V2Organizations"),streams="eng",catalog=g,verify_existing=TRUE,strict=TRUE,delay=0)
d<-tempfile("resumed-");c<-tempfile("clean-")
a<-suppressWarnings(do.call(e$gdelt_search,c(args,list(output_dir=d,workers=4L,continue_on_error=TRUE))))
stopifnot(a$failed_groups==1)
before<-e$gdelt_daily(d)
sel<-function(day) before[before$day==day,,drop=FALSE]
z<-sel("20250613");stopifnot(z$complete,z$matches==0,z$full_day_matches==0)
z<-sel("20250614");stopifnot(!z$complete,z$files==72,is.na(z$full_day_matches),z$matches>0,z$invalid_utf8==1)
gap<-before[before$day>="20250615"&before$day<="20250701",]
stopifnot(nrow(gap)==17,all(!gap$complete),all(gap$observed_files==0),all(is.na(gap$matches)),all(is.na(gap$full_day_matches)))
z<-sel("20250702");stopifnot(!z$complete,z$observed_files==0,is.na(z$matches),is.na(z$full_day_matches))
err<-read.csv(file.path(d,"errors.csv"),colClasses="character")
stopifnot(nrow(err)==1L,err$day=="20250702",grepl("Simulated unavailable",err$error,fixed=TRUE))
z<-sel("20250703");stopifnot(z$complete,z$files==96,z$matches==0,z$rows==190)
led<-e$gdelt_coverage(d,detail=TRUE)
empty<-led[led$name=="20250703000000.gkg.csv.zip",]
stopifnot(nrow(empty)==1L,empty$rows==0,empty$matches==0)
state$fail<-FALSE;state$downloads<-character()
b<-do.call(e$gdelt_search,c(args,list(output_dir=d,workers=4L)))
stopifnot(b$failed_groups==0,length(state$downloads)==87,all(startsWith(state$downloads,"20250702")))
after<-e$gdelt_daily(d)
z<-after[after$day=="20250702",];stopifnot(z$files==87,!z$complete,z$matches>0,is.na(z$full_day_matches))
state$downloads<-character()
cc<-do.call(e$gdelt_search,c(args,list(output_dir=c,workers=1L)))
stopifnot(length(state$downloads)==351L,identical(e$gdelt_coverage(d,detail=TRUE),e$gdelt_coverage(c,detail=TRUE)),identical(after,e$gdelt_daily(c)))
ids<-function(dir) {
  unlist(lapply(e$gdelt_files(dir),function(p) read.csv(p,colClasses="character",check.names=FALSE)$GKGRECORDID),use.names=FALSE)
}
id1<-sort(ids(d));id2<-sort(ids(c));expected<-sort(readLines(file.path(fixture_dir,"expected_ids.txt")))
stopifnot(identical(id1,id2),identical(id1,expected),!anyDuplicated(id1))
cat("PASS: known 1665-slot synthetic outage, observed zeros, valid empty member, listed transfer failure, resume and clean serial ID parity.\n")
cat("Expected and observed IDs:",length(id1),"\n")
unlink(c(d,c,fixture_dir),recursive=TRUE)
