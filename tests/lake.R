library(gdeltResearch)
if(requireNamespace("duckdb",quietly=TRUE)&&requireNamespace("DBI",quietly=TRUE)&&
   utils::packageVersion("duckdb") >= "2.0.1"){
  ns<-asNamespace("gdeltResearch");e<-new.env(parent=parent.env(ns))
  for(nm in ls(ns,all.names=TRUE)){
    if(startsWith(nm,".__"))next
    val<-get(nm,envir=ns,inherits=FALSE)
    if(is.function(val)&&identical(environment(val),ns))environment(val)<-e
    assign(nm,val,envir=e)
  }
  fx<-tempfile("lake-fixtures-");dir.create(fx)
  utils::unzip(file.path("fixtures","outage.zip"),exdir=fx)
  g<-e$.parse_index(readLines(file.path(fx,"manifest.txt")),"eng")
  g<-g[g$day=="20250614",];g<-g[seq_len(3L),];row.names(g)<-NULL
  seen<-new.env();seen$n<-0L;seen$fail<-TRUE
  e$.download_batch<-function(g,paths,retries,timeout){
    if(seen$fail&&any(g$name==target))stop("Simulated source outage.")
    stopifnot(all(file.copy(file.path(fx,"fixtures",g$name),paths)),
      all(file.info(paths)$size==g$bytes),identical(unname(tools::md5sum(paths)),g$md5))
    seen$n<-seen$n+nrow(g)
    invisible(paths)
  }
  target<-g$name[2L]
  cols<-c("GKGRECORDID","DATE","DocumentIdentifier","V2Persons","V2Organizations","V2Locations","Extras")
  d<-tempfile("lake-")
  a<-suppressWarnings(e$gdelt_lake_build("2025-06-14","2025-06-15",d,columns=cols,catalog=g,
     workers=1,continue_on_error=TRUE))
  stopifnot(a$failed_groups==1L,seen$n==1L,identical(a$coverage$status,c("pending","not_listed")))
  seen$fail<-FALSE;seen$n<-0L
  b<-e$gdelt_lake_build("2025-06-14","2025-06-15",d,columns=cols,catalog=g,workers=1)
  stopifnot(b$partitions_written==1L,seen$n==2L,identical(b$coverage$status,c("partial_source_coverage","not_listed")),
            b$transfer$reused_files==1,b$coverage$rows[1L]>0,is.na(b$coverage$rows[2L]))
  c<-suppressWarnings(e$gdelt_lake_query(d,'SELECT * FROM gdelt ORDER BY "GKGRECORDID","DocumentIdentifier"'))
  ref<-e$gdelt_search("2025-06-14","2025-06-14",columns=cols,streams="eng",catalog=g,
      output_dir=tempfile(),workers=1,delay=0)
  x<-read.csv(ref$files[1L],colClasses="character",na.strings=NULL,check.names=FALSE,fileEncoding="UTF-8")
  x<-x[order(x$GKGRECORDID,x$DocumentIdentifier,method="radix"),];row.names(x)<-NULL
  stopifnot(identical(attr(c,"gdelt_coverage"),b$coverage))
  attr(c,"gdelt_coverage")<-NULL;c[[".source_day"]]<-NULL;row.names(c)<-NULL
  stopifnot(identical(c,x))
  seen$n<-0L
  e$.annual_catalogs<-function(...)stop("Frozen-plan replay must not scan the manifest.")
  again<-e$gdelt_lake_build("2025-06-14","2025-06-15",d,columns=cols,workers=1)
  stopifnot(again$partitions_reused==1L,again$transfer$network_files==0,seen$n==0L,
    !length(list.files(file.path(d,".stage"),pattern="\\.csv\\.gz$",recursive=TRUE)))
  cnt<-suppressWarnings(e$gdelt_lake_query(d,
      'SELECT count(*) AS n FROM gdelt WHERE contains(lower("V2Organizations"), lower(?))',
      params=list("Sample Harbor")))
  stopifnot(as.numeric(cnt$n)==sum(grepl("sample harbor",tolower(x$V2Organizations),fixed=TRUE)))
  future<-e$gdelt_lake_coverage(d,"2025-06-16","2025-06-16")
  stopifnot(identical(future$status,"not_requested"),is.na(future$rows))
  err<-try(suppressWarnings(e$gdelt_lake_query(d,"SELECT * FROM gdelt",max_rows=1)),silent=TRUE)
  stopifnot(inherits(err,"try-error"))
  changed<-g[-1L,]
  err<-try(e$gdelt_lake_build("2025-06-14","2025-06-14",d,columns=cols,catalog=changed),silent=TRUE)
  stopifnot(inherits(err,"try-error"))
  # Same length corruption is detected by checksum verification, not only size.
  parquet<-list.files(file.path(d,"parquet"),pattern="\\.parquet$",recursive=TRUE,full.names=TRUE)[1L]
  con<-file(parquet,"r+b");seek(con,where=7L,rw="read");byte<-readBin(con,"raw",1L);seek(con,where=7L,rw="write")
  writeBin(as.raw(bitwXor(as.integer(byte),1L)),con);close(con)
  err<-try(e$gdelt_lake_coverage(d,verify=TRUE),silent=TRUE)
  stopifnot(inherits(err,"try-error"))
  # Realistic GKG fixture contains embedded newlines, duplicate IDs and invalid bytes.
  zfile<-file.path("fixtures","multiline.zip")
  zg<-data.frame(day="20180613",stream="eng",table="gkg",name="20180613161500.gkg.csv.zip",
    bytes=file.info(zfile)$size,md5=unname(tools::md5sum(zfile)),
    url=paste0(e$.base,"20180613161500.gkg.csv.zip"),stringsAsFactors=FALSE)
  e$.download_batch<-function(g,paths,retries,timeout){
    stopifnot(file.copy(zfile,paths[1L]),identical(unname(tools::md5sum(paths)),g$md5))
    invisible(paths)
  }
  mdir<-tempfile("lake-multiline-")
  m<-e$gdelt_lake_build("2018-06-13","2018-06-13",mdir,columns=cols,catalog=zg,chunk_rows=1L)
  mz<-suppressWarnings(e$gdelt_lake_query(mdir,'SELECT * FROM gdelt'))
  stopifnot(nrow(mz)==4L,m$coverage$invalid_utf8==1L,m$coverage$multiline_records==1L,
    sum(duplicated(mz$GKGRECORDID))==1L,
    any(mz$Extras=="<PAGE_AUTHORS>first\n\n second<ff></PAGE_AUTHORS>"))
  unlink(c(d,fx,ref$output_dir,mdir),recursive=TRUE)
  cat("PASS archive: restart, empty/missing distinction, exact retained fields, SQL parameters, cap, immutable listing and checksum.\n")
}
