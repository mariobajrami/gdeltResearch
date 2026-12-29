# Native Parquet checkpoints: parse the verified zipped TSV in bounded R
# blocks and append directly to a temporary DuckDB table. Avoid writing then
# recompressing intermediate CSVs. Retain one lossless checkpoint per source.
.lake_native_part_paths <- function(stage,row,create=TRUE) {
  d<-file.path(stage,"parquet-checkpoints",row$stream,substr(row$day,1L,4L),row$day)
  if(create)d<-.dir(d)
  list(data=file.path(d,paste0(row$name,".parquet")),receipt=file.path(d,paste0(row$name,".rds")))
}
.lake_scan_native_part <- function(con,src,row,q,columns,stage,chunk_rows) {
  row.names(row)<-NULL
  p<-.lake_native_part_paths(stage,row)
  old<-.multi_existing(p,row,TRUE,TRUE);if(!is.null(old))return(old)
  .multi_clean_temporary(p);on.exit(.multi_clean_temporary(p),add=TRUE)
  fields<-c(columns,".source_file",".source_stream",".source_day")
  quoted<-DBI::dbQuoteIdentifier(con,fields)
  tbl<-"gdelt_ingest_part"
  DBI::dbExecute(con,paste0("CREATE TEMP TABLE ",tbl," (",paste(paste(quoted,"VARCHAR"),collapse=", "),")"))
  on.exit(DBI::dbExecute(con,paste0("DROP TABLE IF EXISTS ",tbl)),add=TRUE)
  z<-.scan_blocks(src,row,q[[1L]]$table,function(m){
    d<-as.data.frame(m[,columns,drop=FALSE],stringsAsFactors=FALSE)
    d$.source_file<-row$name;d$.source_stream<-row$stream;d$.source_day<-row$day
    n<-DBI::dbAppendTable(con,tbl,d)
    if(as.numeric(n)!=nrow(d))stop("DuckDB did not load the complete source block.",call.=FALSE)
  },as.integer(chunk_rows),TRUE)
  n<-as.numeric(DBI::dbGetQuery(con,paste0("SELECT count(*) AS n FROM ",tbl))$n)
  if(n!=z$rows||z$malformed!=0)stop("DuckDB source checkpoint count mismatch.",call.=FALSE)
  DBI::dbExecute(con,paste0("COPY ",tbl," TO ",DBI::dbQuoteString(con,paste0(p$data,".part")),
                          " (FORMAT PARQUET, COMPRESSION ZSTD)"))
  n<-as.numeric(DBI::dbGetQuery(con,paste0("SELECT count(*) AS n FROM read_parquet(",
                         DBI::dbQuoteString(con,paste0(p$data,".part")),")"))$n)
  if(n!=z$rows)stop("Native Parquet checkpoint count mismatch.",call.=FALSE)
  ledger<-data.frame(row,query_id="all",rows=z$rows,matches=z$rows,malformed=z$malformed,
    invalid_utf8=z$invalid_utf8,multiline_records=z$multiline_records,
    multiline_extra_lines=z$multiline_extra_lines,raw_stream_audited=TRUE,stringsAsFactors=FALSE)
  .multi_commit(p,row,ledger)
}
.lake_cleanup_stage <- function(stage,g) {
  if(!nrow(g))return(invisible(NULL))
  .multi_clear_parts(stage,g)
  for(i in seq_len(nrow(g))){
    p<-.lake_native_part_paths(stage,g[i,,drop=FALSE],FALSE)
    unlink(c(p$data,p$receipt,paste0(p$data,".part"),paste0(p$receipt,".part")))
  }
  st<-.multi_day_paths(stage,g$day[1L],g$stream[1L],FALSE)
  unlink(c(st$data,st$receipt,paste0(st$data,".part"),paste0(st$receipt,".part")))
  invisible(NULL)
}
.lake_collect_checkpoints <- function(con,g,q,columns,stage,chunk_rows,workers,metrics,continue_on_error) {
  row.names(g)<-NULL
  day<-g$day[1L];stream<-g$stream[1L]
  daily<-.multi_day_paths(stage,day,stream,FALSE)
  old<-.multi_existing(daily,g,TRUE,TRUE)
  if(!is.null(old)){
    metrics$reused_files<-metrics$reused_files+nrow(g)
    metrics$reused_bytes<-metrics$reused_bytes+sum(g$bytes)
    return(list(csv=daily$data,parquet=character(),ledger=old$ledger))
  }
  existing<-vector("list",nrow(g));parts<-vector("list",nrow(g));types<-character(nrow(g));missing<-integer()
  for(i in seq_len(nrow(g))){
    row<-g[i,,drop=FALSE];row.names(row)<-NULL
    native<-.lake_native_part_paths(stage,row,TRUE);a<-.multi_existing(native,row,TRUE,TRUE)
    # Reuse a verified legacy CSV checkpoint if native one is not present.
    if(is.null(a)){
      legacy<-.multi_part_paths(stage,row,FALSE);b<-.multi_existing(legacy,row,TRUE,TRUE)
      if(!is.null(b)){a<-b;parts[[i]]<-legacy;types[i]<-"csv"}
      else {parts[[i]]<-native;types[i]<-"parquet"}
    }else {parts[[i]]<-native;types[i]<-"parquet"}
    existing[i]<-list(a)
    if(is.null(a))missing<-c(missing,i)
  }
  hit<-setdiff(seq_len(nrow(g)),missing)
  metrics$reused_files<-metrics$reused_files+length(hit)
  metrics$reused_bytes<-metrics$reused_bytes+sum(g$bytes[hit])
  failures<-character()
  if(length(missing)){
    tmp<-.dir(tempfile("gdelt-batch-",tmpdir=stage));on.exit(unlink(tmp,recursive=TRUE),add=TRUE)
    for(start in seq.int(1L,length(missing),by=workers)){
      ids<-missing[seq.int(start,min(length(missing),start+workers-1L))]
      files<-file.path(tmp,g$name[ids])
      .multi_download(g[ids,,drop=FALSE],files,3L,300,NULL,metrics)
      for(j in seq_along(ids)){
        i<-ids[j];row<-g[i,,drop=FALSE];row.names(row)<-NULL
        result<-tryCatch(.lake_scan_native_part(con,files[j],row,q,columns,stage,chunk_rows),
          error=function(e){
            if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
            failures<<-c(failures,paste0(row$name,": ",conditionMessage(e)))
            message("Source not finalized: ",row$name);NULL
          })
        if(!is.null(result))existing[i]<-list(result)
        unlink(files[j])
      }
      Sys.sleep(0.15)
    }
  }
  if(length(failures))stop("Unfinished source(s); successful checkpoints retained: ",paste(failures,collapse="; "),call.=FALSE)
  for(i in seq_len(nrow(g))){
    row<-g[i,,drop=FALSE];row.names(row)<-NULL
    a<-.multi_existing(parts[[i]],row,TRUE,TRUE)
    if(is.null(a))stop("A source checkpoint is missing.",call.=FALSE)
    existing[i]<-list(a)
  }
  ledger<-do.call(rbind,lapply(existing,function(x).multiline_ledger(x$ledger)));row.names(ledger)<-NULL
  files<-vapply(parts,function(p)p$data,character(1))
  list(csv=files[types=="csv"],parquet=files[types=="parquet"],ledger=ledger)
}
