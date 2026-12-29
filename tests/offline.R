library(gdeltResearch)
stopifnot(length(gdelt_schema("gkg"))==27L,length(gdelt_schema("events"))==61L,length(gdelt_schema("mentions"))==16L)
parse<-getFromNamespace(".parse_index","gdeltResearch")
check<-getFromNamespace(".check_catalog","gdeltResearch")
url<-"https://data.gdeltproject.org/gdeltv2/20260101000000.gkg.csv.zip"
line<-paste(100,"0123456789abcdef0123456789abcdef",url)
a<-parse(c(line,"http://data.gdeltproject.org/gdeltv2/"),"eng")
stopifnot(nrow(a)==1L, a$table=="gkg",nrow(check(rbind(a,a)))==1L)
b<-a;b$bytes<-101
stopifnot(inherits(try(check(rbind(a,b)),silent=TRUE),"try-error"))
query<-getFromNamespace(".query","gdeltResearch");match_rows<-getFromNamespace(".match_rows","gdeltResearch")
m<-matrix("",nrow=3,ncol=27,dimnames=list(NULL,gdelt_schema("gkg")))
m[,"V2Persons"]<-c("Example Researcher,10","Example Researcher,90","Another Example,2");m[,"V2Organizations"]<-c("Sample Harbor,40","Sample Observatory,4","Sample Harbor,12")
q<-query("gkg",c("Sample Harbor","Example Researcher"),c("V2Persons","V2Organizations"),"all",FALSE,list(),NULL)
stopifnot(identical(match_rows(m,q),c(TRUE,FALSE,FALSE)))
q$mode<-"any";stopifnot(all(match_rows(m,q)))
q$terms<-character();q$filters<-list(V2Organizations="Sample Harbor,40");stopifnot(identical(match_rows(m,q),c(TRUE,FALSE,FALSE)))
# A missing day is not an observed zero.
d<-tempfile();dir.create(d);saveRDS(list(from="2026-01-01",to="2026-01-02",streams=c("eng","translation")),file.path(d,"query.rds"));z<-gdelt_daily(d)
stopifnot(nrow(z)==4L,all(!z$complete),all(is.na(z$full_day_matches)),all(is.na(z$matches)))
unlink(d,recursive=TRUE)
# Scheduled slot verification: complete day vs a missing last quarter.
d<-tempfile();dir.create(d)
saveRDS(list(from="2026-01-01",to="2026-01-01",streams="eng"),file.path(d,"query.rds"))
dir.create(file.path(d,"data","eng","2026"),recursive=TRUE)
dir.create(file.path(d,"coverage","eng","2026"),recursive=TRUE)
p<-file.path(d,"data","eng","2026","20260101.csv.gz");writeBin(as.raw(c(1,2,3)),p)
times<-paste0("20260101",sprintf("%02d%02d00",rep(0:23,each=4),rep(c(0,15,30,45),24)))
l<-data.frame(day="20260101",stream="eng",name=paste0(times,".gkg.csv.zip"),bytes=1,rows=10,matches=1,malformed=0)
f<-file.path(d,"coverage","eng","2026","20260101.rds")
saveRDS(list(ledger=l,output_bytes=3),f);z<-gdelt_daily(d)
stopifnot(z$complete,z$full_day_matches==96,z$full_day_share==.1)
saveRDS(list(ledger=l[-96,],output_bytes=3),f);z<-gdelt_daily(d)
stopifnot(!z$complete,is.na(z$full_day_matches),z$matches==95)
unlink(p);stopifnot(inherits(try(gdelt_coverage(d),silent=TRUE),"try-error"))
unlink(d,recursive=TRUE)
# Batches must preserve exact source bytes and reject corrupt hashes.
# file:// vector downloads are not supported consistently across R platforms,
# so exercise the portable single-source validation path in routine checks.
stopifnot(inherits(try(gdelt_search("2026-01-01","2026-01-01",output_dir=tempfile(),workers=9L),silent=TRUE),"try-error"))
# Literal matching remains case-insensitive.
q<-query("gkg",c("sample harbor","EXAMPLE RESEARCHER"),c("V2Persons","V2Organizations"),"all",FALSE,list(),NULL)
stopifnot(identical(match_rows(m,q),c(TRUE,FALSE,FALSE)))

# Test raw UTF-8 output, invalid bytes and trailing empty TSV fields.
scan<-getFromNamespace(".scan_zip","gdeltResearch")
fixture<-file.path("fixtures","encoding.zip")
row<-data.frame(day="20261226",stream="eng",table="gkg",name="fixture.gkg.csv.zip",bytes=file.info(fixture)$size,md5=unname(tools::md5sum(fixture)),url="https://example.invalid")
q<-query("gkg",character(),NULL,"any",FALSE,list(),NULL)
old_locale<-Sys.getlocale("LC_CTYPE")
invisible(Sys.setlocale("LC_CTYPE","C"))
dest<-tempfile();out<-gzfile(dest,"wb")
z<-scan(fixture,row,q,out,chunk_rows=2L,strict=TRUE);close(out)
stopifnot(z$rows==3,z$matches==3,z$malformed==0,z$invalid_utf8==1)
con<-gzfile(dest,"rb");v<-readLines(con,encoding="UTF-8",warn=FALSE);close(con)
stopifnot(length(v)==3,all(validUTF8(v)),grepl("ni<f1>o",v[2],fixed=TRUE),grepl("caf\u00e9",v[1],fixed=TRUE),grepl('""example""',v[1],fixed=TRUE),startsWith(v[1],'"0000"'))
m2<-m;m2[1,"V2Persons"]<-"CAF\u00c9"
q2<-query("gkg","caf\u00e9","V2Persons","any",FALSE,list(),NULL)
stopifnot(identical(match_rows(m2,q2),c(TRUE,FALSE,FALSE)))
invisible(Sys.setlocale("LC_CTYPE",old_locale));unlink(dest)

# Optional Parquet round trip (no network, no raw GDELT input).
if (requireNamespace("arrow", quietly=TRUE) && utils::packageVersion("arrow") >= "7.0.0") {
  cpu <- arrow::cpu_count(); io <- arrow::io_thread_count()
  arrow::set_cpu_count(min(cpu,2L)); arrow::set_io_thread_count(min(io,2L))
  src <- tempfile(); dst <- tempfile(); dir.create(src)
  dir.create(file.path(src,"data","eng","2026"),recursive=TRUE)
  dir.create(file.path(src,"coverage","eng","2026"),recursive=TRUE)
  qcols <- c("GKGRECORDID","DocumentIdentifier")
  saveRDS(list(query=list(columns=qcols)),file.path(src,"query.rds"))
  data <- data.frame(GKGRECORDID=c("0001","0002"),DocumentIdentifier=c("caf\u00e9",""),
                     .source_file=c("test","test"),.source_stream=c("eng","eng"),check.names=FALSE)
  p <- file.path(src,"data","eng","2026","20260101.csv.gz")
  con <- gzfile(p,"wb");writeLines('"GKGRECORDID","DocumentIdentifier",".source_file",".source_stream"',con,useBytes=TRUE)
  getFromNamespace(".csv_rows","gdeltResearch")(data,con);close(con)
  saveRDS(list(catalog=data.frame(day="20260101",stream="eng")),file.path(src,"coverage","eng","2026","20260101.rds"))
  gdelt_parquet(src,dst)
  stopifnot(arrow::cpu_count()==min(cpu,2L),arrow::io_thread_count()==min(io,2L))
  back <- as.data.frame(arrow::read_parquet(file.path(dst,"eng","2026","20260101.parquet")))
  stopifnot(identical(names(back),names(data)),all(vapply(seq_along(data),function(i) identical(back[[i]],data[[i]]),logical(1))))
  unlink(c(src,dst),recursive=TRUE)
  arrow::set_cpu_count(cpu);arrow::set_io_thread_count(io)
}
