# Incremental batches keep old Parquet and receipts immutable.
# v1 readers cannot open a v2 marker, so they cannot silently omit new batches.
.lake_ingest_partition <- function(con,p,g,q,columns,stage,chunk_rows,workers,
                                   verify_existing,metrics,continue_on_error) {
  day<-g$day[1L];stream<-g$stream[1L]
  old<-.lake_receipt(p,g,verify_existing,TRUE)
  if(!is.null(old)){
    state<-"reused";metrics$reused_files<-metrics$reused_files+nrow(g)
    metrics$reused_bytes<-metrics$reused_bytes+sum(g$bytes)
  }else{
    a<-.lake_collect_checkpoints(con,g,q,columns,.dir(stage),chunk_rows,workers,
                                 metrics,continue_on_error)
    led<-a$ledger
    if(any(led$malformed!=0)||any(led$matches!=led$rows)||!all(led$raw_stream_audited%in%TRUE)||
       !identical(sort(led$name),sort(g$name)))stop("Source ledger did not certify all rows.",call.=FALSE)
    r<-.lake_copy(con,a$csv,p$data,columns,day,sum(led$rows),parquet=a$parquet)
    receipt<-list(catalog=g,ledger=led,parquet_bytes=r$parquet_bytes,
      parquet_md5=r$parquet_md5,created_utc=format(Sys.time(),tz="UTC",usetz=TRUE))
    saveRDS(receipt,paste0(p$receipt,".part"))
    if(!file.rename(r$path,p$data)||!file.rename(paste0(p$receipt,".part"),p$receipt))
      stop("Cannot commit Parquet partition and receipt.",call.=FALSE)
    .lake_receipt(p,g,TRUE);state<-"written"
    message(day," ",stream,": ",sum(led$rows)," metadata rows; ",round(r$parquet_bytes/1e6,2)," MB Parquet.")
  }
  .lake_cleanup_stage(stage,g)
  state
}
.lake_delta_root <- function(path,day,stream) file.path(path,"deltas",stream,substr(day,1L,4L),day)
.lake_delta_paths <- function(path,day,stream,batch,create=FALSE) {
  dir<-file.path(.lake_delta_root(path,day,stream),batch)
  if(create)dir<-.dir(dir)
  list(plan=file.path(dir,"plan.rds"),data=file.path(dir,"data.parquet"),
       receipt=file.path(dir,"receipt.rds"))
}
.lake_read_batch <- function(p,kind,stage,verify,repair) {
  if(!file.exists(p$plan)){
    if(file.exists(p$data)||file.exists(p$receipt))stop("Local archive partition lacks a source plan.",call.=FALSE)
    return(NULL)
  }
  g<-readRDS(p$plan)
  if(!is.data.frame(g)||!identical(names(g),names(.empty_catalog()))||anyNA(g)||anyDuplicated(g$name)||
     (verify&&!identical(g,.check_catalog(g))))stop("Invalid or changed source plan.",call.=FALSE)
  a<-if(!repair&&file.exists(p$data)&&!file.exists(p$receipt)&&file.exists(paste0(p$receipt,".part")))NULL
      else .lake_receipt(p,g,verify,repair)
  if(!is.null(a)){
    l<-a$ledger
    if(!is.data.frame(l)||!identical(sort(l$name),sort(g$name))||anyNA(l$rows)||
       any(l$rows<0)||anyNA(l$malformed)||any(l$malformed!=0)||anyNA(l$matches)||any(l$matches!=l$rows)||
       !all(l$raw_stream_audited%in%TRUE))
      stop("Invalid local archive source receipt.",call.=FALSE)
  }
  list(paths=p,catalog=g,receipt=a,batch=kind,stage=stage)
}
.lake_batches <- function(path,day,stream,verify=FALSE,repair=FALSE,format="gdelt-lake-v2") {
  p<-.lake_paths(path,day,stream)
  base<-.lake_read_batch(p,"base",file.path(path,".stage"),verify,repair)
  bs<-if(is.null(base))list() else list(base)
  root<-.lake_delta_root(path,day,stream)
  ids<-sort(list.files(root,pattern="^[0-9]{6}$",full.names=FALSE))
  if(length(ids)&&format!="gdelt-lake-v2")stop("Incremental partitions require an upgraded archive marker.",call.=FALSE)
  if(length(ids)&&is.null(base))stop("Incremental partitions lack the initial source plan.",call.=FALSE)
  if(length(ids))for(id in ids){
    d<-.lake_read_batch(.lake_delta_paths(path,day,stream,id),id,
       file.path(path,".delta-stage",stream,day,id),verify,repair)
    if(!is.null(d))bs[[length(bs)+1L]]<-d
  }
  for(b in bs)if(nrow(b$catalog)&&(!all(b$catalog$day==day)||!all(b$catalog$stream==stream)))
    stop("Partition source plan has incorrect day or stream.",call.=FALSE)
  .lake_catalog_union(bs)
  bs
}
.lake_catalog_union <- function(bs) {
  if(!length(bs))return(.empty_catalog())
  g<-do.call(rbind,lapply(bs,function(b)b$catalog))
  if(anyDuplicated(g$name))stop("Overlapping source files across archive partitions; refusing to count twice.",call.=FALSE)
  g<-g[order(g$day,g$stream,g$table,g$name),,drop=FALSE];row.names(g)<-NULL
  g
}
.lake_upgrade <- function(path) {
  marker<-file.path(path,"lake.rds");backup<-file.path(path,"lake-v1.rds")
  part<-file.path(path,"lake-v2.rds.part")
  # Recovery of the power-loss window between two non-overwriting renames.
  if(!file.exists(marker)&&file.exists(backup)){
    old<-readRDS(backup)
    if(!identical(old$format,"gdelt-lake-v1"))stop("Unrecognized previous manifest.",call.=FALSE)
    old$format<-"gdelt-lake-v2"
    if(!file.exists(part))saveRDS(old,part)
    if(!identical(readRDS(part),old)||!file.rename(part,marker))stop("Cannot recover archive-format upgrade.",call.=FALSE)
    return(old)
  }
  cfg<-.lake_config(path)
  if(cfg$format=="gdelt-lake-v2")return(cfg)
  if(file.exists(backup))stop("A previous format backup already exists; inspect archive metadata before retrying.",call.=FALSE)
  next_cfg<-cfg;next_cfg$format<-"gdelt-lake-v2"
  saveRDS(next_cfg,part)
  if(!file.rename(marker,backup))stop("Cannot preserve previous archive marker.",call.=FALSE)
  if(!file.rename(part,marker)){
    file.rename(backup,marker)
    stop("Cannot upgrade archive marker; original data is unchanged.",call.=FALSE)
  }
  next_cfg
}
gdelt_lake_refresh <- function(from,to,lake_dir,catalog=NULL,
    cache_dir=file.path(lake_dir,"catalog"),workers=2L,chunk_rows=2000L,
    continue_on_error=FALSE,verify_existing=TRUE,memory_limit="512MB",threads=2L) {
  .lake_require();.bounds(from,to)
  if(!dir.exists(lake_dir))stop("Build an initial archive before refreshing it.",call.=FALSE)
  path<-normalizePath(lake_dir,winslash="/",mustWork=TRUE)
  for(x in list(continue_on_error,verify_existing))
    if(!is.logical(x)||length(x)!=1L||is.na(x))stop("Flags must be TRUE or FALSE.",call.=FALSE)
  if(!is.numeric(workers)||length(workers)!=1L||!is.finite(workers)||workers!=as.integer(workers)||workers<1L||workers>8L||
     !is.numeric(chunk_rows)||length(chunk_rows)!=1L||!is.finite(chunk_rows)||chunk_rows!=as.integer(chunk_rows)||chunk_rows<1L)
    stop("Invalid workers or chunk_rows.",call.=FALSE)
  if(!is.null(catalog))catalog<-.check_catalog(catalog)
  lock<-file.path(path,".build-lock")
  if(!dir.create(lock,showWarnings=FALSE))stop("Local archive is locked; use only one writer.",call.=FALSE)
  on.exit(unlink(lock,recursive=TRUE),add=TRUE)
  cfg<-.lake_upgrade(path);q<-.multi_queries(cfg$table,list(all=list()),cfg$columns)
  con<-.lake_conn(memory_limit,threads);on.exit(DBI::dbDisconnect(con,shutdown=TRUE),add=TRUE)
  metrics<-list2env(list(network_files=0,source_bytes=0,cache_files=0,cache_bytes=0,reused_files=0,reused_bytes=0),parent=emptyenv())
  failed<-0L;written<-0L;reused<-0L;new_sources<-0L
  ranges<-.year_ranges(from,to);years<-vapply(ranges,function(x)substr(x[1L],1L,4L),character(1))
  process_year<-function(yr,x){
    rr<-ranges[[match(yr,years)]]
    days<-format(seq(as.Date(rr[1]),as.Date(rr[2]),by="day"),"%Y%m%d")
    groups<-split(x,paste(x$day,x$stream,sep="_"))
    for(day in days)for(stream in cfg$streams){
      g<-groups[[paste(day,stream,sep="_")]]
      if(is.null(g))g<-.empty_catalog()
      row.names(g)<-NULL
      tryCatch({
        bs<-.lake_batches(path,day,stream,verify_existing,TRUE,cfg$format)
        old<-.lake_catalog_union(bs)
        # Compare all previously planned records, including unfinalized batches,
        # against a full official listing for this day. Never revise or delete.
        matched<-match(old$name,g$name)
        if(anyNA(matched))stop("Source listing removed a previously planned ZIP: ",day," ",stream,". No source was replaced.",call.=FALSE)
        cmp<-g[matched,,drop=FALSE];row.names(cmp)<-NULL
        if(!identical(old,cmp))stop("A previously planned ZIP has changed metadata; use a new archive.",call.=FALSE)
        if(!length(bs)){
          # For a new date store an empty immutable base plan, then append the
          # actual listing in a delta. This also records an observed absence.
          p<-.lake_paths(path,day,stream,TRUE);.atomic_rds(.empty_catalog(),p$plan)
          bs<-.lake_batches(path,day,stream,verify_existing,TRUE,cfg$format)
        }
        added<-g[!g$name%in%old$name,,drop=FALSE];row.names(added)<-NULL
        if(nrow(added)){
          ids<-list.files(.lake_delta_root(path,day,stream),pattern="^[0-9]{6}$")
          n<-if(length(ids))max(as.integer(ids))+1L else 1L
          if(n>999999L)stop("Too many incremental batches for one day.",call.=FALSE)
          batch<-sprintf("%06d",n)
          p<-.lake_delta_paths(path,day,stream,batch,TRUE);.atomic_rds(added,p$plan)
          new_sources<<-new_sources+nrow(added)
          bs[[length(bs)+1L]]<-.lake_read_batch(p,batch,
            file.path(path,".delta-stage",stream,day,batch),verify=FALSE,repair=FALSE)
          .lake_catalog_union(bs)
        }
        for(b in bs)if(nrow(b$catalog)){
          if(!is.null(b$receipt)){
            # Already checked once while taking this refresh snapshot.
            metrics$reused_files<-metrics$reused_files+nrow(b$catalog)
            metrics$reused_bytes<-metrics$reused_bytes+sum(b$catalog$bytes)
            reused<<-reused+1L
            .lake_cleanup_stage(b$stage,b$catalog)
          }else{
            state<-.lake_ingest_partition(con,b$paths,b$catalog,q,cfg$columns,b$stage,chunk_rows,workers,
              verify_existing,metrics,continue_on_error)
            if(state=="written")written<<-written+1L else reused<<-reused+1L
          }
        }
      },error=function(e){
        failed<<-failed+1L;log<-file.path(path,"errors.csv")
        utils::write.table(data.frame(day=day,stream=stream,error=conditionMessage(e)),log,
          append=file.exists(log),col.names=!file.exists(log),row.names=FALSE,sep=",",qmethod="double")
        if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
        message("Not finalized: ",day," ",stream," (",conditionMessage(e),")")
      })
    }
  }
  if(is.null(catalog)) .annual_catalogs(from,to,cfg$table,cfg$streams,cache_dir,TRUE,3L,300,years,process_year)
  else for(yr in years){
    rr<-ranges[[match(yr,years)]];b<-.bounds(rr[1],rr[2])
    process_year(yr,catalog[catalog$day>=b[1]&catalog$day<=b[2]&catalog$table==cfg$table&catalog$stream%in%cfg$streams,,drop=FALSE])
  }
  if(failed)warning(failed," day/stream refreshes not finalized; see errors.csv.",call.=FALSE)
  invisible(list(lake_dir=path,partitions_written=written,partitions_reused=reused,
    new_sources=new_sources,failed_groups=failed,transfer=as.list(metrics),
    coverage=gdelt_lake_coverage(path,from,to)))
}
# Export directly through DuckDB's COPY operator; do not materialize rows in R.
gdelt_lake_export <- function(lake_dir,sql,output_file,format=c("parquet","csv.gz"),
    from=NULL,to=NULL,streams=NULL,params=NULL,memory_limit="512MB",threads=2L,
    verify=FALSE,checksum=TRUE) {
  .lake_require();sql<-.lake_sql(sql);format<-match.arg(format)
  if(!is.character(output_file)||length(output_file)!=1L||is.na(output_file)||!nzchar(output_file))
    stop("Supply a new output_file.",call.=FALSE)
  ext<-if(format=="parquet")"\\.parquet$" else "\\.csv\\.gz$"
  if(!grepl(ext,output_file,ignore.case=TRUE))stop("Output file extension does not match export format.",call.=FALSE)
  for(x in list(verify,checksum))if(!is.logical(x)||length(x)!=1L||is.na(x))stop("Flags must be TRUE or FALSE.",call.=FALSE)
  dir<-.dir(dirname(output_file));dest<-file.path(dir,basename(output_file))
  if(file.exists(dest)||dir.exists(dest))stop("Refusing to overwrite an existing export.",call.=FALSE)
  snap<-.lake_snapshot(lake_dir,from,to,streams,verify)
  con<-.lake_conn(memory_limit,threads);on.exit(DBI::dbDisconnect(con,shutdown=TRUE),add=TRUE)
  .lake_view(con,snap)
  tmp<-tempfile("gdelt-export-",tmpdir=dir,fileext=if(format=="parquet")".parquet" else ".csv.gz")
  on.exit(unlink(tmp),add=TRUE)
  opt<-if(format=="parquet")"(FORMAT PARQUET, COMPRESSION ZSTD)" else "(FORMAT CSV, HEADER TRUE, COMPRESSION GZIP)"
  command<-paste0("COPY (",sql,") TO ",DBI::dbQuoteString(con,tmp)," ",opt)
  rows<-if(is.null(params))DBI::dbExecute(con,command) else DBI::dbExecute(con,command,params=params)
  if(!file.exists(tmp)||is.na(file.info(tmp)$size)||file.info(tmp)$size<=0||
     length(rows)!=1L||is.na(rows)||rows<0)stop("Export did not produce a valid file and row count.",call.=FALSE)
  bytes<-file.info(tmp)$size;md5<-if(checksum)unname(tools::md5sum(tmp)) else NA_character_
  if(file.exists(dest)||!file.rename(tmp,dest))stop("Cannot commit export without overwriting an existing file.",call.=FALSE)
  if(any(!snap$coverage$complete))warning("Incomplete source coverage; inspect the returned coverage table.",call.=FALSE)
  invisible(list(file=dest,format=format,rows=as.numeric(rows),bytes=bytes,md5=md5,coverage=snap$coverage))
}
