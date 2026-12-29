# Local archive: one fixed schema; immutable base and incremental Parquet partitions.
# Raw GDELT codes remain text. Only finalized/checksummed partitions enter SQL.
.lake_require <- function() {
  if(!requireNamespace("DBI",quietly=TRUE)||!requireNamespace("duckdb",quietly=TRUE)|| utils::packageVersion("duckdb") < "2.0.1")
    stop("Install optional packages DBI and duckdb (version 2.0.1 or later) first.",call.=FALSE)
}
.lake_config <- function(path) {
  f<-file.path(path,"lake.rds")
  if(!file.exists(f))stop("Not a gdeltResearch local archive.",call.=FALSE)
  a<-readRDS(f)
  if(!is.list(a)||length(a$format)!=1L||is.na(a$format)||!a$format%in%c("gdelt-lake-v1","gdelt-lake-v2"))stop("Unsupported local archive format.",call.=FALSE)
  a
}
.lake_conn <- function(memory_limit,threads) {
  .lake_require()
  if(!is.character(memory_limit)||length(memory_limit)!=1L||is.na(memory_limit)||
     !grepl("^[0-9]+(\\.[0-9]+)?[[:space:]]*(MB|GB|MiB|GiB)$",memory_limit,ignore.case=TRUE))
    stop("memory_limit must be a positive size such as '512MB' or '2GB'.",call.=FALSE)
  if(as.numeric(sub("[[:space:]]*[A-Za-z]+$","",memory_limit))<=0)stop("memory_limit must be positive.",call.=FALSE)
  if(!is.numeric(threads)||length(threads)!=1L||!is.finite(threads)||threads!=as.integer(threads)||threads<1L||threads>2L)
    stop("threads must be 1 or 2.",call.=FALSE)
  DBI::dbConnect(duckdb::duckdb(config=list(threads=as.character(threads),memory_limit=memory_limit,
      preserve_insertion_order="false",autoinstall_known_extensions="false",
      autoload_known_extensions="false"),shared_home=FALSE),dbdir=":memory:")
}
.lake_paths <- function(path,day,stream,create=FALSE) {
  p<-function(kind,ext) {
    d<-file.path(path,kind,stream,substr(day,1L,4L))
    if(create)d<-.dir(d)
    file.path(d,paste0(day,ext))
  }
  list(plan=p("plans",".rds"),data=p("parquet",".parquet"),receipt=p("receipts",".rds"))
}
.lake_receipt <- function(p,plan,verify=FALSE,repair=FALSE) {
  r<-p$receipt;part<-paste0(r,".part")
  if(!file.exists(r)&&file.exists(p$data)&&file.exists(part)&&repair){
    a<-readRDS(part)
    if(!identical(a$catalog,plan)||file.info(p$data)$size!=a$parquet_bytes||
       unname(tools::md5sum(p$data))!=a$parquet_md5||!file.rename(part,r))
      stop("Could not recover local archive receipt.",call.=FALSE)
  }
  if(file.exists(p$data)!=file.exists(r))stop("Unpaired local archive partition; resume the build or examine receipts.",call.=FALSE)
  if(!file.exists(r))return(NULL)
  a<-readRDS(r)
  if(!identical(a$catalog,plan)||file.info(p$data)$size!=a$parquet_bytes||
     (verify&&unname(tools::md5sum(p$data))!=a$parquet_md5))
    stop("Local archive partition or frozen catalog differs from receipt.",call.=FALSE)
  a
}
.lake_literals <- function(con,x) paste0("[",paste(DBI::dbQuoteString(con,x),collapse=","),"]")
# Direct finalization from native Parquet checkpoints, or compatible legacy CSV.
.lake_copy <- function(con,csv,dest,columns,day,expected,parquet=character()) {
  fields<-c(columns,".query_id",".source_file",".source_stream")
  dest_fields<-c(columns,".source_file",".source_stream")
  quoted<-DBI::dbQuoteIdentifier(con,dest_fields)
  src<-character()
  if(length(csv)){
    types<-paste0("{",paste(paste0(DBI::dbQuoteString(con,fields),": 'VARCHAR'"),collapse=","),"}")
    csv_args<-.lake_literals(con,normalizePath(csv,winslash="/",mustWork=TRUE))
    csv_sql<-paste0("read_csv(",csv_args,
      ", header=true, auto_detect=false, columns=",types,", delim=',', quote='\"', escape='\"', ",
      "force_not_null=", .lake_literals(con,fields),", strict_mode=true, null_padding=false, parallel=false, max_line_size=16777216, buffer_size=33554432)")
    src<-c(src,paste0("SELECT ",paste(quoted,collapse=", "),", ",DBI::dbQuoteString(con,day),
                    ' AS ".source_day" FROM ',csv_sql))
  }
  if(length(parquet)){
    paths<-.lake_literals(con,normalizePath(parquet,winslash="/",mustWork=TRUE))
    all_fields<-DBI::dbQuoteIdentifier(con,c(dest_fields,".source_day"))
    src<-c(src,paste0("SELECT ",paste(all_fields,collapse=", ")," FROM read_parquet(",paths,")"))
  }
  if(!length(src))stop("No source files to finalize.",call.=FALSE)
  src<-paste(src,collapse=" UNION ALL ")
  tmp<-paste0(dest,".part")
  if(file.exists(tmp))unlink(tmp)
  on.exit(unlink(tmp),add=TRUE)
  DBI::dbExecute(con,paste0("COPY (",src,") TO ",DBI::dbQuoteString(con,tmp)," (FORMAT PARQUET, COMPRESSION ZSTD)"))
  n<-as.numeric(DBI::dbGetQuery(con,paste0("SELECT count(*) AS n FROM read_parquet(",DBI::dbQuoteString(con,tmp),")"))$n)
  if(!identical(n,as.numeric(expected)))stop("Parquet row count differs from verified GDELT source.",call.=FALSE)
  if(file.exists(dest))stop("Refusing to overwrite local archive.",call.=FALSE)
  # Return a checked temporary path, renamed only after receipt is staged.
  final_tmp<-paste0(dest,".ready")
  if(file.exists(final_tmp))unlink(final_tmp)
  if(!file.rename(tmp,final_tmp))stop("Cannot stage Parquet partition.",call.=FALSE)
  list(path=final_tmp,parquet_bytes=file.info(final_tmp)$size,parquet_md5=unname(tools::md5sum(final_tmp)))
}
#' Build a local Parquet archive. Use only one writer at a time.
gdelt_lake_build <- function(from,to,lake_dir,table=c("gkg","events","mentions"),
    columns=NULL,streams="eng",catalog=NULL,cache_dir=file.path(lake_dir,"catalog"),
    refresh=FALSE,workers=2L,chunk_rows=2000L,continue_on_error=FALSE,
    verify_existing=TRUE,memory_limit="512MB",threads=2L) {
  .lake_require(); .bounds(from,to)
  table<-match.arg(table);streams<-sort(unique(match.arg(streams,names(.index),several.ok=TRUE)))
  if(is.null(columns))columns<-gdelt_schema(table)
  q<-.multi_queries(table,list(all=list()),columns)
  for(x in list(refresh,continue_on_error,verify_existing))
    if(!is.logical(x)||length(x)!=1L||is.na(x))stop("Flags must be TRUE or FALSE.",call.=FALSE)
  if(!is.numeric(workers)||length(workers)!=1L||!is.finite(workers)||workers!=as.integer(workers)||workers<1L||workers>8L||
     !is.numeric(chunk_rows)||length(chunk_rows)!=1L||!is.finite(chunk_rows)||chunk_rows!=as.integer(chunk_rows)||chunk_rows<1L)
    stop("Invalid workers or chunk_rows.",call.=FALSE)
  if(!is.null(catalog))catalog<-.check_catalog(catalog)
  path<-.dir(lake_dir)
  cfg<-list(format="gdelt-lake-v2",table=table,columns=columns,streams=streams)
  f<-file.path(path,"lake.rds")
  if(file.exists(f)) {
    oldcfg<-.lake_config(path);oldcfg$format<-cfg$format
    if(!identical(oldcfg,cfg))stop("Use a separate lake_dir for a different table, schema or streams.",call.=FALSE)
  } else {
    if(length(list.files(path,all.files=TRUE,no..=TRUE)))stop("New lake_dir must be empty.",call.=FALSE)
    .atomic_rds(cfg,f)
  }
  lock<-file.path(path,".build-lock")
  if(!dir.create(lock,showWarnings=FALSE))stop("Local archive is locked; use only one writer. Check for an active build before clearing a stale lock.",call.=FALSE)
  on.exit(unlink(lock,recursive=TRUE),add=TRUE)
  con<-.lake_conn(memory_limit,threads);on.exit(DBI::dbDisconnect(con,shutdown=TRUE),add=TRUE)
  stage<-.dir(file.path(path,".stage"))
  metrics<-list2env(list(network_files=0,source_bytes=0,cache_files=0,cache_bytes=0,reused_files=0,reused_bytes=0),parent=emptyenv())
  failed<-0L;written<-0L;reused<-0L
  ranges<-.year_ranges(from,to); years<-vapply(ranges,function(x)substr(x[1L],1L,4L),character(1))
  process_year<-function(yr,x=NULL){
    rr<-ranges[[match(yr,years)]]
    days<-format(seq(as.Date(rr[1]),as.Date(rr[2]),by="day"),"%Y%m%d")
    groups<-if(is.null(x))list() else split(x,paste(x$day,x$stream,sep="_"))
    for(day in days)for(stream in streams){
      g<-groups[[paste(day,stream,sep="_")]]
      if(is.null(g))g<-.empty_catalog()
      row.names(g)<-NULL
      p<-.lake_paths(path,day,stream,TRUE)
      tryCatch({
        # Reuse frozen plans without opening or re-parsing the upstream index.
        # An explicit catalog or refresh deliberately checks for discrepancies.
        if(is.null(catalog)&&!refresh&&file.exists(p$plan))g<-readRDS(p$plan)
        else if(is.null(x))stop("Frozen local plan is missing.",call.=FALSE)
        if(file.exists(p$plan)){
          if(!identical(readRDS(p$plan),g))stop("Source listing changed for ",day," ",stream,"; use a new archive for a revised snapshot.",call.=FALSE)
        }else .atomic_rds(g,p$plan)
        if(nrow(g)){
          state<-.lake_ingest_partition(con,p,g,q,columns,stage,chunk_rows,workers,
                                        verify_existing,metrics,continue_on_error)
          if(state=="written")written<<-written+1L else reused<<-reused+1L
        }
      },error=function(e){
        failed<<-failed+1L
        log<-file.path(path,"errors.csv")
        utils::write.table(data.frame(day=day,stream=stream,error=conditionMessage(e)),log,
          append=file.exists(log),col.names=!file.exists(log),row.names=FALSE,sep=",",qmethod="double")
        if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
        message("Not finalized: ",day," ",stream," (",conditionMessage(e),")")
      })
    }
  }
  if(is.null(catalog)) {
    has_plan<-vapply(ranges,function(rr){
      days<-format(seq(as.Date(rr[1]),as.Date(rr[2]),by="day"),"%Y%m%d")
      all(vapply(days,function(day)all(vapply(streams,function(stream)
        file.exists(.lake_paths(path,day,stream)$plan),logical(1))),logical(1)))
    },logical(1))
    needed<-if(refresh)years else years[!has_plan]
    if(length(needed)) .annual_catalogs(from,to,table,streams,cache_dir,refresh,3L,300,needed,process_year)
    for(yr in setdiff(years,needed))process_year(yr)
  } else for(yr in years){
    rr<-ranges[[match(yr,years)]];b<-.bounds(rr[1],rr[2])
    process_year(yr,catalog[catalog$day>=b[1]&catalog$day<=b[2]&catalog$table==table&catalog$stream%in%streams,,drop=FALSE])
  }
  if(failed)warning(failed," day/stream partitions not finalized; see errors.csv.",call.=FALSE)
  invisible(list(lake_dir=path,partitions_written=written,partitions_reused=reused,failed_groups=failed,
                 transfer=as.list(metrics),coverage=gdelt_lake_coverage(path,from,to)))
}
.lake_selection <- function(path,from,to,streams) {
  cfg<-.lake_config(path)
  streams<-if(is.null(streams))cfg$streams else unique(match.arg(streams,cfg$streams,several.ok=TRUE))
  if(is.null(from)!=is.null(to))stop("Specify both from and to, or neither.",call.=FALSE)
  if(is.null(from)){
    dates<-sub("\\.rds$","",basename(list.files(file.path(path,"plans"),pattern="^[0-9]{8}\\.rds$",recursive=TRUE)))
    if(!length(dates))return(data.frame(day=character(),stream=character()))
    from<-as.Date(min(dates),"%Y%m%d");to<-as.Date(max(dates),"%Y%m%d")
  }
  b<-.bounds(from,to)
  expand.grid(day=format(seq(.date(from),.date(to),by="day"),"%Y%m%d"),stream=streams,stringsAsFactors=FALSE)
}
# Assemble one consistent snapshot; an in-progress append cannot be queried.
.lake_snapshot <- function(path,from,to,streams,verify) {
  grid<-.lake_selection(path,from,to,streams)
  cfg<-.lake_config(path)
  parts<-vector("list",nrow(grid))
  lec<-lapply(seq_len(nrow(grid)),function(i){
    day<-grid$day[i];stream<-grid$stream[i]
    z<-data.frame(day=day,stream=stream,listed_files=NA_integer_,observed_files=0L,
      rows=NA_real_,source_bytes=NA_real_,parquet_bytes=NA_real_,invalid_utf8=NA_real_,
      multiline_records=NA_real_,complete=FALSE,status="not_requested",stringsAsFactors=FALSE)
    ps<-.lake_batches(path,day,stream,verify=verify,repair=FALSE,format=cfg$format)
    if(length(ps)){
      g<-.lake_catalog_union(ps);z$listed_files<-nrow(g);z$source_bytes<-sum(g$bytes)
      z$status<-if(nrow(g))"pending" else "not_listed"
      active<-Filter(function(b)!is.null(b$receipt),ps)
      if(length(active)){
        l<-do.call(rbind,lapply(active,function(b)b$receipt$ledger))
        z$observed_files<-nrow(l);z$rows<-sum(l$rows)
        z$parquet_bytes<-sum(vapply(active,function(b)as.numeric(b$receipt$parquet_bytes),numeric(1)))
        z$invalid_utf8<-sum(l$invalid_utf8);z$multiline_records<-sum(l$multiline_records)
        target<-paste0(day,sprintf("%02d%02d00",rep(0:23,each=4),rep(c(0,15,30,45),24)))
        z$complete<-identical(sort(substr(l$name,1L,14L)),target)&&all(l$malformed==0)&&nrow(l)==nrow(g)
        z$status<-if(z$complete)"complete" else if(nrow(l)<nrow(g))"partial_acquisition" else "partial_source_coverage"
        parts[[i]]<<-vapply(active,function(b)b$paths$data,character(1))
      }
    }
    z
  })
  ans<-if(length(lec))do.call(rbind,lec) else grid
  row.names(ans)<-NULL
  list(coverage=ans,files=as.character(unlist(parts,use.names=FALSE)))
}
gdelt_lake_coverage <- function(lake_dir,from=NULL,to=NULL,streams=NULL,verify=FALSE) {
  .lake_snapshot(lake_dir,from,to,streams,verify)$coverage
}
.lake_sql <- function(sql) {
  if(!is.character(sql)||length(sql)!=1L||is.na(sql)||!grepl("^\\s*(SELECT|WITH)\\b",sql,ignore.case=TRUE,perl=TRUE))
    stop("Supply a trusted SELECT or WITH query using the local view gdelt.",call.=FALSE)
  sub(";[[:space:]]*$","",trimws(sql))
}
.lake_view <- function(con,snap) {
  if(!length(snap$files))stop("No finalized source partitions in the selected range.",call.=FALSE)
  paths<-normalizePath(snap$files,winslash="/",mustWork=TRUE)
  DBI::dbExecute(con,paste0("CREATE TEMP VIEW gdelt AS SELECT * FROM read_parquet(",.lake_literals(con,paths),")"))
}
# Open one immutable snapshot and reuse the engine for many SQL statements.
gdelt_lake_open <- function(lake_dir,from=NULL,to=NULL,streams=NULL,
    memory_limit="512MB",threads=2L,verify=FALSE) {
  .lake_require()
  snap<-.lake_snapshot(lake_dir,from,to,streams,verify)
  con<-.lake_conn(memory_limit,threads);ok<-FALSE
  on.exit(if(!ok)DBI::dbDisconnect(con,shutdown=TRUE),add=TRUE)
  .lake_view(con,snap);ok<-TRUE
  structure(list(connection=con,coverage=snap$coverage),class="gdelt_lake_session")
}
gdelt_lake_close <- function(session) {
  if(!inherits(session,"gdelt_lake_session"))stop("Not a gdeltResearch SQL session.",call.=FALSE)
  if(DBI::dbIsValid(session$connection))DBI::dbDisconnect(session$connection,shutdown=TRUE)
  invisible(TRUE)
}
gdelt_lake_sql <- function(session,sql,params=NULL,max_rows=100000L) {
  .lake_require();sql<-.lake_sql(sql)
  if(!inherits(session,"gdelt_lake_session")||!DBI::dbIsValid(session$connection))
    stop("Open a valid archive session first with gdelt_lake_open().",call.=FALSE)
  if(!is.numeric(max_rows)||length(max_rows)!=1L||!is.finite(max_rows)||max_rows<1L||
     max_rows>1e7||max_rows!=as.integer(max_rows))stop("max_rows must be an integer from 1 to 10000000.",call.=FALSE)
  res<-DBI::dbSendQuery(session$connection,sql);on.exit(DBI::dbClearResult(res),add=TRUE)
  if(!is.null(params))DBI::dbBind(res,params)
  result<-DBI::dbFetch(res,n=as.integer(max_rows)+1L)
  if(nrow(result)>max_rows)stop("Result exceeds max_rows; aggregate or filter in SQL, or use gdelt_lake_export().",call.=FALSE)
  attr(result,"gdelt_coverage")<-session$coverage
  if(any(!session$coverage$complete))warning("Incomplete source coverage; inspect attr(result, 'gdelt_coverage').",call.=FALSE)
  result
}
gdelt_lake_query <- function(lake_dir,sql,from=NULL,to=NULL,streams=NULL,params=NULL,
    memory_limit="512MB",threads=2L,max_rows=100000L,verify=FALSE) {
  session<-gdelt_lake_open(lake_dir,from,to,streams,memory_limit,threads,verify)
  on.exit(gdelt_lake_close(session),add=TRUE)
  gdelt_lake_sql(session,sql,params,max_rows)
}
