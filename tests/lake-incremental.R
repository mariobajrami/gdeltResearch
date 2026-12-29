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
  fx<-tempfile("refresh-fixtures-");dir.create(fx)
  utils::unzip(file.path("fixtures","outage.zip"),exdir=fx)
  full_catalog<-e$.check_catalog(e$.parse_index(readLines(file.path(fx,"manifest.txt")),"eng"))
  g<-full_catalog[full_catalog$day=="20250614",][1:6,];row.names(g)<-NULL
  seen<-new.env();seen$files<-character();seen$fail<-FALSE
  e$.download_batch<-function(g,paths,retries,timeout){
    if(seen$fail&&any(g$name==target))stop("Simulated interruption during delta.")
    stopifnot(all(file.copy(file.path(fx,"fixtures",g$name),paths)),
      all(file.info(paths)$size==g$bytes),identical(unname(tools::md5sum(paths)),g$md5))
    seen$files<-c(seen$files,g$name);invisible(paths)
  }
  cols<-c("GKGRECORDID","DATE","DocumentIdentifier","V2Persons","V2Organizations","V2Locations","Extras")
  d<-tempfile("refresh-");base<-e$gdelt_lake_build("2025-06-14","2025-06-14",d,columns=cols,catalog=g[1:2,],workers=1)
  stopifnot(base$transfer$network_files==2)
  # Simulate the precise old v1 marker; refresh safely upgrades metadata only.
  marker<-file.path(d,"lake.rds");oldcfg<-readRDS(marker);oldcfg$format<-"gdelt-lake-v1";saveRDS(oldcfg,marker)
  bfile<-file.path(d,"parquet","eng","2025","20250614.parquet");base_hash<-unname(tools::md5sum(bfile))
  session<-e$gdelt_lake_open(d)
  before<-suppressWarnings(e$gdelt_lake_sql(session,'SELECT count(*) AS n FROM gdelt'))
  target<-g$name[4L];seen$fail<-TRUE;seen$files<-character()
  a<-suppressWarnings(e$gdelt_lake_refresh("2025-06-14","2025-06-14",d,catalog=g[1:5,],workers=1,continue_on_error=TRUE))
  stopifnot(a$failed_groups==1L,a$new_sources==3L,identical(seen$files,g$name[3L]),
    a$coverage$listed_files==5L,a$coverage$observed_files==2L,
    a$coverage$status=="partial_acquisition",identical(unname(tools::md5sum(bfile)),base_hash),
    identical(readRDS(file.path(d,"lake-v1.rds")),oldcfg),readRDS(marker)$format=="gdelt-lake-v2")
  partial<-suppressWarnings(e$gdelt_lake_query(d,'SELECT count(*) AS n FROM gdelt'))
  stopifnot(identical(as.numeric(partial$n),as.numeric(before$n)))
  # Resume the interrupted delta AND append one new ZIP from a later snapshot.
  seen$fail<-FALSE;seen$files<-character()
  b<-e$gdelt_lake_refresh("2025-06-14","2025-06-14",d,catalog=g,workers=1)
  stopifnot(b$new_sources==1L,b$partitions_written==2L,b$transfer$network_files==3,
    b$transfer$reused_files==3,identical(seen$files,g$name[4:6]),
    b$coverage$listed_files==6L,b$coverage$observed_files==6L,b$coverage$status=="partial_source_coverage",
    identical(unname(tools::md5sum(bfile)),base_hash))
  # The old open session still uses the immutable initial snapshot.
  frozen<-suppressWarnings(e$gdelt_lake_sql(session,'SELECT count(*) AS n FROM gdelt'))
  stopifnot(identical(as.numeric(frozen$n),as.numeric(before$n)))
  e$gdelt_lake_close(session);e$gdelt_lake_close(session)
  stopifnot(inherits(try(e$gdelt_lake_sql(session,"SELECT count(*) FROM gdelt"),silent=TRUE),"try-error"))
  session2<-e$gdelt_lake_open(d)
  x<-suppressWarnings(e$gdelt_lake_sql(session2,'SELECT * FROM gdelt ORDER BY ".source_file","GKGRECORDID","DocumentIdentifier"'))
  e$gdelt_lake_close(session2)
  ref<-e$gdelt_search("2025-06-14","2025-06-14",columns=cols,streams="eng",catalog=g,
      output_dir=tempfile(),workers=1,delay=0)
  y<-read.csv(ref$files[1L],colClasses="character",na.strings=NULL,check.names=FALSE,fileEncoding="UTF-8")
  y<-y[order(y$.source_file,y$GKGRECORDID,y$DocumentIdentifier,method="radix"),];row.names(y)<-NULL
  attr(x,"gdelt_coverage")<-NULL;x[[".source_day"]]<-NULL;row.names(x)<-NULL
  stopifnot(identical(x,y))
  seen$files<-character()
  c<-e$gdelt_lake_refresh("2025-06-14","2025-06-14",d,catalog=g,workers=1)
  stopifnot(c$new_sources==0L,c$transfer$network_files==0,c$transfer$reused_files==6,identical(seen$files,character()))
  # A snapshot missing or revising an already planned source must be rejected.
  wrong<-g[-1L,];err<-try(e$gdelt_lake_refresh("2025-06-14","2025-06-14",d,catalog=wrong),silent=TRUE)
  stopifnot(inherits(err,"try-error"))
  wrong<-g;wrong$md5[1]<-paste(rep("a",32),collapse="")
  err<-try(e$gdelt_lake_refresh("2025-06-14","2025-06-14",d,catalog=wrong),silent=TRUE)
  stopifnot(inherits(err,"try-error"),identical(e$gdelt_lake_coverage(d),b$coverage))
  # Export more rows than the guarded R result limit without returning the rows.
  out<-tempfile("refresh-export-");dir.create(out)
  file<-file.path(out,"all.parquet")
  exp<-suppressWarnings(e$gdelt_lake_export(d,'SELECT "GKGRECORDID", CAST(i AS INTEGER) AS repetition FROM gdelt CROSS JOIN range(10) t(i);',file))
  stopifnot(exp$rows==10*nrow(y),exp$bytes>0L,identical(unname(tools::md5sum(file)),exp$md5),
            identical(exp$coverage,b$coverage))
  # Independently read the resulting Parquet and verify all rows were exported.
  con<-e$.lake_conn("512MB",1L)
  actual<-DBI::dbGetQuery(con,paste0("SELECT count(*) AS n FROM read_parquet(",DBI::dbQuoteString(con,normalizePath(file,winslash="/")),")"))
  stopifnot(as.numeric(actual$n)==exp$rows)
  DBI::dbDisconnect(con,shutdown=TRUE)
  csv<-file.path(out,"filtered.csv.gz")
  z<-suppressWarnings(e$gdelt_lake_export(d,'SELECT "GKGRECORDID","V2Organizations" FROM gdelt WHERE contains(lower("V2Organizations"),lower(?))',
    csv,format="csv.gz",params=list("Sample Harbor")))
  expected<-sum(grepl("sample harbor",tolower(y$V2Organizations),fixed=TRUE))
  stopifnot(z$rows==expected,nrow(read.csv(csv,colClasses="character",na.strings=NULL))==expected)
  empty<-suppressWarnings(e$gdelt_lake_export(d,'SELECT "GKGRECORDID" FROM gdelt WHERE 1=0',
    file.path(out,"empty.csv.gz"),format="csv.gz"))
  stopifnot(empty$rows==0L,identical(readLines(gzfile(empty$file)),"GKGRECORDID"))
  err<-try(e$gdelt_lake_export(d,"SELECT * FROM gdelt",file),silent=TRUE)
  stopifnot(inherits(err,"try-error"),identical(unname(tools::md5sum(file)),exp$md5),
            !length(list.files(out,pattern="^gdelt-export-")))
  # New dates and observed absence: no data must not appear as zero rows.
  unseen<-e$gdelt_lake_refresh("2025-06-15","2025-06-15",d,catalog=g[0,])
  stopifnot(unseen$coverage$status=="not_listed",is.na(unseen$coverage$rows))
  # Snapshot remembers the prior queried rows, including keys with duplicate IDs.
  all<-e$gdelt_lake_coverage(d)
  stopifnot(nrow(all)==2L,all$observed_files[1]==6L,all$status[2]=="not_listed")
  # Test restoration after a process died in the marker-upgrade rename window.
  recover<-tempfile("marker-recovery-");dir.create(recover)
  saveRDS(oldcfg,file.path(recover,"lake-v1.rds"))
  recovered<-e$.lake_upgrade(recover)
  stopifnot(recovered$format=="gdelt-lake-v2",file.exists(file.path(recover,"lake.rds")))
  # A day with 95 slots becomes complete only when the final slot is acquired.
  day96<-full_catalog[full_catalog$day=="20250613",];row.names(day96)<-NULL
  stopifnot(nrow(day96)==96L)
  complete_dir<-tempfile("refresh-complete-")
  first<-e$gdelt_lake_build("2025-06-13","2025-06-13",complete_dir,
        columns=cols,catalog=day96[-96L,],workers=2L)
  stopifnot(first$coverage$observed_files==95L,!first$coverage$complete)
  seen$files<-character()
  last<-e$gdelt_lake_refresh("2025-06-13","2025-06-13",complete_dir,catalog=day96,workers=2L)
  stopifnot(last$coverage$complete,last$coverage$observed_files==96L,
        last$transfer$network_files==1L,last$transfer$reused_files==95L,identical(seen$files,day96$name[96L]))
  exact<-e$gdelt_lake_query(complete_dir,"SELECT count(*) AS n FROM gdelt")
  stopifnot(as.numeric(exact$n)==last$coverage$rows,last$coverage$rows>first$coverage$rows)
  # Previous prototypes left gzip CSV source checkpoints; reuse them without a
  # download, mixing verified legacy and new native Parquet checkpoints.
  legacy<-tempfile("legacy-stage-");dir.create(legacy)
  cfg<-readRDS(file.path(d,"lake.rds"));saveRDS(cfg,file.path(legacy,"lake.rds"))
  gp<-g[1:2,];row.names(gp)<-NULL
  lp<-e$.lake_paths(legacy,"20250614","eng",TRUE);e$.atomic_rds(gp,lp$plan)
  q<-e$.multi_queries("gkg",list(all=list()),cols)
  e$.multi_scan_part(file.path(fx,"fixtures",gp$name[1]),gp[1,,drop=FALSE],q,cols,file.path(legacy,".stage"),2L,TRUE)
  seen$files<-character()
  mixed<-e$gdelt_lake_build("2025-06-14","2025-06-14",legacy,columns=cols,catalog=gp,workers=1)
  stopifnot(mixed$transfer$network_files==1L,mixed$transfer$reused_files==1L,identical(seen$files,gp$name[2]))
  mz<-suppressWarnings(e$gdelt_lake_query(legacy,'SELECT * FROM gdelt ORDER BY ".source_file","GKGRECORDID","DocumentIdentifier"'))
  attr(mz,"gdelt_coverage")<-NULL;mz[[".source_day"]]<-NULL;row.names(mz)<-NULL
  mref<-y[y$.source_file%in%gp$name,,drop=FALSE];row.names(mref)<-NULL
  stopifnot(identical(mz,mref))
  unlink(c(d,fx,ref$output_dir,out,recover,complete_dir,legacy),recursive=TRUE)
  cat("PASS incremental: migration, interruption, exact parity, zero retransfers, immutable sources, export, missing day.\n")
}
