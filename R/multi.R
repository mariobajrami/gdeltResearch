# Multi-query workflow uses common selected columns and one parsed source per file.
.is_multi <- function(output_dir) {
  p<-file.path(output_dir,"query.rds")
  file.exists(p)&&identical(readRDS(p)$kind,"multi")
}
.require_multi <- function(output_dir) {
  cfg<-readRDS(file.path(output_dir,"query.rds"))
  if(!identical(cfg$kind,"multi"))stop("Not a multi-query output directory.",call.=FALSE)
  cfg
}
.multi_queries <- function(table,queries,columns) {
  if(!is.list(queries)||!length(queries)||is.null(names(queries))||anyNA(names(queries))||
     any(!nzchar(names(queries)))||any(grepl("[\r\n\t]",names(queries)))||anyDuplicated(names(queries))) stop("queries must be a nonempty named list with unique names.",call.=FALSE)
  allowed<-c("terms","fields","mode","regex","filters")
  z<-lapply(queries,function(q){
    if(!is.list(q)||length(q)&& (is.null(names(q))||anyDuplicated(names(q))||!all(names(q)%in%allowed))) stop("Each query must be a named list of terms, fields, mode, regex or filters.",call.=FALSE)
    terms<-if(is.null(q$terms)) character() else q$terms
    mode<-if(is.null(q$mode)) "any" else match.arg(q$mode,c("any","all"))
    regex<-if(is.null(q$regex)) FALSE else q$regex
    filters<-if(is.null(q$filters)) list() else q$filters
    if(!is.logical(regex)||length(regex)!=1L||is.na(regex))stop("regex must be TRUE or FALSE.",call.=FALSE)
    .query(table,terms,q$fields,mode,regex,filters,columns)
  })
  z
}
.multi_header <- function(columns) paste0('"',paste(c(columns,".query_id",".source_file",".source_stream"),collapse='","'),'"')
.scan_zip_multi <- function(path,row,queries,columns,out,chunk_rows,strict) {
  matched<-stats::setNames(numeric(length(queries)),names(queries))
  z<-.scan_blocks(path,row,queries[[1L]]$table,function(m){
    for(id in names(queries)){
      keep<-.match_rows(m,queries[[id]])
      matched[id]<<-matched[id]+sum(keep)
      if(any(keep)){
        d<-as.data.frame(m[keep,columns,drop=FALSE],stringsAsFactors=FALSE)
        d$.query_id<-id;d$.source_file<-row$name;d$.source_stream<-row$stream
        .csv_rows(d,out)
      }
    }
  },chunk_rows,strict)
  l<-lapply(names(queries),function(id) data.frame(row,query_id=id,rows=z$rows,matches=unname(matched[id]),malformed=z$malformed,invalid_utf8=z$invalid_utf8,multiline_records=z$multiline_records,multiline_extra_lines=z$multiline_extra_lines,raw_stream_audited=TRUE,stringsAsFactors=FALSE))
  ans<-do.call(rbind,l);row.names(ans)<-NULL;ans
}
.multi_part_paths <- function(out,row,create=TRUE) {
  dir<-file.path(out,"checkpoints",row$stream,substr(row$day,1,4),row$day)
  if(create)dir<-.dir(dir)
  list(data=file.path(dir,paste0(row$name,".csv.gz")),receipt=file.path(dir,paste0(row$name,".rds")))
}
.multi_day_paths <- function(out,day,stream,create=TRUE) {
  if(create)return(.group_paths(out,day,stream))
  list(data=file.path(out,"data",stream,substr(day,1,4),paste0(day,".csv.gz")),receipt=file.path(out,"coverage",stream,substr(day,1,4),paste0(day,".rds")))
}
.multi_existing <- function(p,catalog,verify=TRUE,repair=FALSE) {
  data<-p$data;receipt<-p$receipt;rpart<-paste0(receipt,".part")
  if(file.exists(data)&&file.exists(receipt)){
    a<-readRDS(receipt)
    if(!identical(a$catalog,catalog)||file.info(data)$size!=a$output_bytes||
       (verify&&unname(tools::md5sum(data))!=a$output_md5)) stop("Existing multi-query extract differs from catalog or checksum: ",data,call.=FALSE)
    return(a)
  }
  if(file.exists(data)&&!file.exists(receipt)&&file.exists(rpart)){
    a<-readRDS(rpart)
    if(identical(a$catalog,catalog)&&file.info(data)$size==a$output_bytes&&unname(tools::md5sum(data))==a$output_md5){
      if(repair){if(!file.rename(rpart,receipt))stop("Cannot recover receipt.",call.=FALSE);return(a)}
      return(a)
    }
  }
  if(file.exists(data)||file.exists(receipt)) stop("Unpaired multi-query output: ",data,call.=FALSE)
  NULL
}
.multi_commit <- function(p,catalog,ledger) {
  part<-paste0(p$data,".part");rpart<-paste0(p$receipt,".part")
  z<-list(catalog=catalog,ledger=ledger,output_bytes=file.info(part)$size,output_md5=unname(tools::md5sum(part)),finished_utc=format(Sys.time(),tz="UTC",usetz=TRUE))
  saveRDS(z,rpart)
  if(file.exists(p$data)||file.exists(p$receipt))stop("Refusing to overwrite a multi-query output.",call.=FALSE)
  if(!file.rename(part,p$data)||!file.rename(rpart,p$receipt))stop("Could not finalize multi-query output.",call.=FALSE)
  z
}
.multi_clean_temporary <- function(p) {
  unlink(paste0(p$data,".part"))
  if(!file.exists(p$data)) unlink(paste0(p$receipt,".part"))
}
.multi_scan_part <- function(src,row,queries,columns,out,chunk_rows,strict) {
  row.names(row)<-NULL
  p<-.multi_part_paths(out,row)
  old<-.multi_existing(p,row,TRUE,TRUE);if(!is.null(old))return(old)
  .multi_clean_temporary(p);on.exit(.multi_clean_temporary(p),add=TRUE)
  con<-gzfile(paste0(p$data,".part"),"wb",compression=6)
  ledger<-tryCatch({
    writeLines(.multi_header(columns),con,useBytes=TRUE)
    .scan_zip_multi(src,row,queries,columns,con,chunk_rows,strict)
  },finally=close(con))
  .multi_commit(p,row,ledger)
}
.multi_clear_parts <- function(out,g) {
  for(i in seq_len(nrow(g))){
    p<-.multi_part_paths(out,g[i,,drop=FALSE],create=FALSE)
    unlink(c(p$data,p$receipt,paste0(p$data,".part"),paste0(p$receipt,".part")))
  }
}
# Cache is opt-in and stored in a dedicated subdirectory. Evict only files
# matching official GDELT ZIP names; never delete unrelated directory content.
.zip_cache_open <- function(raw_cache_dir,cache_max_gb){
  if(is.null(raw_cache_dir))return(NULL)
  if(length(cache_max_gb)!=1L||!is.numeric(cache_max_gb)||!is.finite(cache_max_gb)||cache_max_gb<=0)stop("cache_max_gb must be positive.",call.=FALSE)
  p<-.dir(file.path(raw_cache_dir,"gdeltResearch-zip-cache"))
  marker<-file.path(p,".gdeltResearch-cache-v1")
  if(!file.exists(marker)){
    if(length(list.files(p,all.files=TRUE,no..=TRUE)))stop("Cache directory is not empty and has no gdeltResearch marker.",call.=FALSE)
    writeLines("Managed gdeltResearch ZIP cache; eviction enabled.",marker)
  }
  list(path=p,max_bytes=cache_max_gb*1e9)
}
.zip_cache_trim <- function(cache,reserve=0){
  if(is.null(cache))return(invisible(NULL))
  files<-list.files(cache$path,pattern=.source_pattern,full.names=TRUE)
  info<-file.info(files)
  if(length(files)){
    symlink<-Sys.readlink(files);link<-!is.na(symlink)&nzchar(symlink)
    sel<-!is.na(info$size)&!info$isdir&!link;files<-files[sel];info<-info[sel,,drop=FALSE]
    ord<-order(info$mtime,files);size<-sum(info$size)
    for(i in ord){
      if(size+reserve<=cache$max_bytes)break
      if(unlink(files[i])==0L&&!file.exists(files[i]))size<-size-info$size[i]
    }
    if(size+reserve>cache$max_bytes)stop("Cannot enforce ZIP cache size limit.",call.=FALSE)
  } else if(reserve>cache$max_bytes)stop("ZIP exceeds cache size limit.",call.=FALSE)
  invisible(NULL)
}
.zip_cache_valid <- function(path,row){
  file.exists(path)&&!isTRUE(file.info(path)$isdir)&&file.info(path)$size==row$bytes&&
    identical(tolower(unname(tools::md5sum(path))),tolower(row$md5))
}
.multi_download <- function(g,paths,retries,timeout,cache,metrics){
  if(is.null(cache)){.download_batch(g,paths,retries,timeout);metrics$network_files<-metrics$network_files+nrow(g);metrics$source_bytes<-metrics$source_bytes+sum(g$bytes);return(invisible(paths))}
  .zip_cache_trim(cache)
  hit<-logical(nrow(g))
  for(i in seq_len(nrow(g))){
    path<-file.path(cache$path,g$name[i]);row<-g[i,,drop=FALSE]
    link<-Sys.readlink(path);if(!is.na(link)&&nzchar(link))stop("Symbolic link in managed ZIP cache.",call.=FALSE)
    if(.zip_cache_valid(path,row)){
      if(file.copy(path,paths[i],overwrite=FALSE)&&.zip_cache_valid(paths[i],row)){
        hit[i]<-TRUE;invisible(Sys.setFileTime(path,Sys.time()))
      }else unlink(paths[i])
    }else if(file.exists(path))unlink(path)
  }
  metrics$cache_files<-metrics$cache_files+sum(hit)
  metrics$cache_bytes<-metrics$cache_bytes+sum(g$bytes[hit])
  miss<-which(!hit)
  if(length(miss)){
    .download_batch(g[miss,,drop=FALSE],paths[miss],retries,timeout)
    metrics$network_files<-metrics$network_files+length(miss)
    metrics$source_bytes<-metrics$source_bytes+sum(g$bytes[miss])
    for(i in miss) if(g$bytes[i]<=cache$max_bytes){
      row<-g[i,,drop=FALSE];p<-file.path(cache$path,g$name[i])
      if(!file.exists(p)){
        .zip_cache_trim(cache,reserve=row$bytes)
        tmp<-tempfile(tmpdir=cache$path);on.exit(unlink(tmp),add=TRUE)
        if(!file.copy(paths[i],tmp)||!.zip_cache_valid(tmp,row)||!file.rename(tmp,p))stop("Could not write verified ZIP cache file.",call.=FALSE)
      }
    }
  }
  .zip_cache_trim(cache)
  invisible(paths)
}
.multi_group <- function(g,queries,columns,out,chunk_rows,strict,retries,timeout,delay,verify_existing,workers,cache,metrics,continue_on_error=FALSE){
  row.names(g)<-NULL
  p<-.multi_day_paths(out,g$day[1],g$stream[1])
  old<-.multi_existing(p,g,verify_existing,TRUE)
  if(!is.null(old)){metrics$reused_files<-metrics$reused_files+nrow(g);metrics$reused_bytes<-metrics$reused_bytes+sum(g$bytes);.multi_clear_parts(out,g);return(old)}
  existing<-vector("list",nrow(g));missing<-integer()
  for(i in seq_len(nrow(g))){
    row<-g[i,,drop=FALSE];row.names(row)<-NULL
    old_part<-.multi_existing(.multi_part_paths(out,row),row,TRUE,TRUE)
    existing[i]<-list(old_part)
    if(is.null(old_part))missing<-c(missing,i)
  }
  reuse<-setdiff(seq_len(nrow(g)),missing);metrics$reused_files<-metrics$reused_files+length(reuse);metrics$reused_bytes<-metrics$reused_bytes+sum(g$bytes[reuse])
  scan_failures<-character()
  if(length(missing)){
    tmp<-.dir(tempfile(tmpdir=dirname(p$data)));on.exit(unlink(tmp,recursive=TRUE),add=TRUE)
    for(start in seq.int(1L,length(missing),by=workers)){
      ids<-missing[seq.int(start,min(length(missing),start+workers-1L))]
      files<-file.path(tmp,g$name[ids])
      .multi_download(g[ids,,drop=FALSE],files,retries,timeout,cache,metrics)
      for(j in seq_along(ids)){
        i<-ids[j];row<-g[i,,drop=FALSE];row.names(row)<-NULL
        result<-tryCatch(.multi_scan_part(files[j],row,queries,columns,out,chunk_rows,strict),error=function(e){
          if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
          scan_failures<<-c(scan_failures,paste0(row$name,": ",conditionMessage(e)))
          message("Source not finalized; valid sources will continue: ",row$name)
          NULL
        })
        if(!is.null(result))existing[i]<-list(result)
        unlink(files[j])
      }
      if(delay>0)Sys.sleep(delay)
    }
  }
  if(length(scan_failures))stop("Unfinished source(s); successful checkpoints retained: ",paste(scan_failures,collapse="; "),call.=FALSE)
  # Merge checkpoint CSVs by streaming physical lines; daily output is
  # committed before removing checkpoints. Quoted multiline fields are preserved.
  .multi_clean_temporary(p);on.exit(.multi_clean_temporary(p),add=TRUE)
  con<-gzfile(paste0(p$data,".part"),"wb",compression=9)
  tryCatch({
    header<-.multi_header(columns);writeLines(header,con,useBytes=TRUE)
    for(i in seq_len(nrow(g))){
      row<-g[i,,drop=FALSE];row.names(row)<-NULL
      part<-.multi_part_paths(out,row,FALSE)
      a<-.multi_existing(part,row,TRUE,TRUE)
      if(is.null(a))stop("Checkpoint vanished before daily merge.",call.=FALSE)
      inc<-gzfile(part$data,"rb")
      tryCatch({
        h<-readLines(inc,n=1L,warn=FALSE,encoding="UTF-8")
        if(!identical(h,header))stop("Checkpoint header mismatch.",call.=FALSE)
        repeat{
          z<-readLines(inc,n=chunk_rows,warn=FALSE,encoding="UTF-8");if(!length(z))break
          writeLines(z,con,useBytes=TRUE)
        }
      },finally=close(inc))
    }
  },finally=close(con))
  led<-do.call(rbind,lapply(existing,function(x).multiline_ledger(x$ledger)));row.names(led)<-NULL
  a<-.multi_commit(p,g,led)
  .multi_clear_parts(out,g)
  a
}
gdelt_search_multi <- function(from,to,queries,table=c("gkg","events","mentions"),columns=NULL,streams=c("eng","translation"),output_dir,cache_dir=file.path(output_dir,"catalog"),refresh=FALSE,chunk_rows=2000L,strict=TRUE,retries=3L,timeout=300,delay=0.15,continue_on_error=FALSE,verify_existing=TRUE,catalog=NULL,workers=2L,raw_cache_dir=NULL,cache_max_gb=2,progress=TRUE,progress_every=10L) {
  if(!is.numeric(workers)||length(workers)!=1L||is.na(workers)||!is.finite(workers)||workers!=as.integer(workers)||workers<1||workers>8)stop("workers must be an integer from 1 to 8.",call.=FALSE)
  .download_limits(retries,timeout)
  if(!is.numeric(chunk_rows)||length(chunk_rows)!=1L||is.na(chunk_rows)||!is.finite(chunk_rows)||chunk_rows<1||chunk_rows!=as.integer(chunk_rows)||
     !is.numeric(retries)||length(retries)!=1L||is.na(retries)||!is.finite(retries)||retries<1||retries!=as.integer(retries)||
     !is.numeric(delay)||length(delay)!=1L||is.na(delay)||!is.finite(delay)||delay<0)stop("Invalid processing limits.",call.=FALSE)
  if(!is.numeric(progress_every)||length(progress_every)!=1L||!is.finite(progress_every)||progress_every<1||progress_every!=as.integer(progress_every))stop("progress_every must be a positive integer.",call.=FALSE)
  for(b in list(strict,refresh,verify_existing,continue_on_error,progress)) if(!is.logical(b)||length(b)!=1L||is.na(b))stop("Processing flags must be TRUE or FALSE.",call.=FALSE)
  .bounds(from,to);table<-match.arg(table);streams<-sort(unique(match.arg(streams,names(.index),several.ok=TRUE)))
  if(is.null(columns))columns<-gdelt_schema(table)
  q<-.multi_queries(table,queries,columns)
  if(!is.null(catalog))catalog<-.check_catalog(catalog)
  out<-.dir(output_dir)
  cfg<-list(version="0.2.0",kind="multi",from=as.character(.date(from)),to=as.character(.date(to)),streams=streams,queries=q,table=table,columns=columns,strict=strict,custom_catalog=catalog)
  cfgf<-file.path(out,"query.rds")
  if(file.exists(cfgf)){if(!identical(readRDS(cfgf),cfg))stop("Use a separate output_dir for a different query, date range or workflow.",call.=FALSE)}else .atomic_rds(cfg,cfgf)
  cache<-.zip_cache_open(raw_cache_dir,cache_max_gb)
  .zip_cache_trim(cache)
  metrics<-list2env(list(network_files=0,source_bytes=0,cache_files=0,cache_bytes=0,reused_files=0,reused_bytes=0),parent=emptyenv())
  ranges<-.year_ranges(from,to);errors<-0L;plans<-.dir(file.path(out,"plan"))
  years<-vapply(ranges,function(x)substr(x[1L],1L,4L),character(1))
  pfs<-stats::setNames(file.path(plans,paste0(years,".rds")),years)
  needed<-years[!file.exists(pfs)|refresh]
  save_plan<-function(yr,x){
    rr<-ranges[[match(yr,years)]];pf<-pfs[[yr]]
    row.names(x)<-NULL
    if(file.exists(pf)){
      if(!identical(readRDS(pf)$catalog,x))stop("Refreshed catalog differs from the frozen multi-query plan; use a new output directory.",call.=FALSE)
    }else .atomic_rds(list(from=rr[1],to=rr[2],catalog=x),pf)
  }
  if(length(needed)){
    if(progress)message("Preparing ",length(needed)," annual catalog(s); no source ZIP downloads yet.")
    if(is.null(catalog)) .annual_catalogs(from,to,table,streams,cache_dir,refresh,retries,timeout,needed,save_plan)
    else for(yr in needed){
      rr<-ranges[[match(yr,years)]];a<-.bounds(rr[1],rr[2])
      x<-catalog[catalog$day>=a[1]&catalog$day<=a[2]&catalog$table==table&catalog$stream%in%streams,,drop=FALSE]
      save_plan(yr,x)
    }
  }
  totals<-vapply(pfs,function(f){x<-readRDS(f)$catalog;c(files=nrow(x),bytes=sum(x$bytes))},numeric(2))
  total_files<-sum(totals["files",]);total_bytes<-sum(totals["bytes",])
  completed_files<-0;completed_bytes<-0;fresh_bytes<-0;groups_done<-0L;start_time<-proc.time()[["elapsed"]]
  if(progress)message(sprintf("Plan: %.0f source files, %.2f GB compressed (not disk retention).",total_files,total_bytes/1e9))
  for(i in seq_along(ranges)){
    x<-readRDS(pfs[[years[i]]])$catalog
    if(!nrow(x))next
    for(g in split(x,paste(x$day,x$stream,sep="_"))){
      row.names(g)<-NULL
      prior_reused<-metrics$reused_bytes
      tryCatch({
        z<-.multi_group(g,q,columns,out,as.integer(chunk_rows),strict,as.integer(retries),timeout,delay,verify_existing,as.integer(workers),cache,metrics,continue_on_error)
        completed_files<-completed_files+nrow(g);completed_bytes<-completed_bytes+sum(g$bytes)
        fresh_bytes<-fresh_bytes+max(0,sum(g$bytes)-(metrics$reused_bytes-prior_reused))
        groups_done<-groups_done+1L
        mm<-tapply(z$ledger$matches,z$ledger$query_id,sum)
        message(g$day[1]," ",g$stream[1],": ",paste(names(mm),mm,sep="=",collapse=", ")," (",nrow(g)," files)")
        if(progress&&(groups_done==1L||groups_done%%as.integer(progress_every)==0L||completed_files==total_files)){
          elapsed<-proc.time()[["elapsed"]]-start_time; remaining<-max(0,total_bytes-completed_bytes)
          eta<-if(remaining==0)"0.00 h" else if(fresh_bytes>0&&elapsed>0)sprintf("%.2f h",remaining*elapsed/fresh_bytes/3600) else "not yet available"
          message(sprintf("Progress: %.0f/%.0f files (%.1f%%); %.2f/%.2f GB; ETA %s (approximate).",completed_files,total_files,100*completed_files/max(1,total_files),completed_bytes/1e9,total_bytes/1e9,eta))
        }
      },error=function(e){
        log<-file.path(out,"errors.csv");rec<-data.frame(day=g$day[1],stream=g$stream[1],error=conditionMessage(e),stringsAsFactors=FALSE)
        utils::write.table(rec,log,sep=",",row.names=FALSE,col.names=!file.exists(log),append=file.exists(log),qmethod="double")
        errors<<-errors+1L;if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
      })
    }
  }
  if(errors)warning(errors," groups failed; completed source checkpoints retained. Rerun same query.",call.=FALSE)
  invisible(list(output_dir=out,files=gdelt_files(out),coverage=gdelt_multi_coverage(out),failed_groups=errors,transfer=as.list(metrics),progress=list(total_files=total_files,total_bytes=total_bytes,completed_files=completed_files,completed_bytes=completed_bytes,elapsed_seconds=proc.time()[["elapsed"]]-start_time)))
}
.multi_collect <- function(output_dir,summarize=FALSE){
  .require_multi(output_dir);pfs<-list.files(file.path(output_dir,"plan"),pattern="\\.rds$",full.names=TRUE)
  plans<-list();groups<-list();k<-0L
  for(pf in pfs){
    plan<-readRDS(pf);x<-plan$catalog
    if(summarize)plan$catalog<-x[,c("day","stream"),drop=FALSE]
    plans[[length(plans)+1L]]<-plan
    if(!nrow(x))next
    for(g in split(x,paste(x$day,x$stream,sep="_"))){
      row.names(g)<-NULL;p<-.multi_day_paths(output_dir,g$day[1],g$stream[1],FALSE)
      a<-.multi_existing(p,g,FALSE,FALSE)
      if(!is.null(a)){
        k<-k+1L;groups[[k]]<-list(day=g$day[1],stream=g$stream[1],listed=nrow(g),finished=file.exists(p$receipt),ledger=.multiline_ledger(a$ledger),files=p$data)
      }else{
        l<-list();files<-character();n<-0L
        for(i in seq_len(nrow(g))){
          row<-g[i,,drop=FALSE];row.names(row)<-NULL;part<-.multi_part_paths(output_dir,row,FALSE)
          z<-.multi_existing(part,row,FALSE,FALSE)
          if(!is.null(z)){n<-n+1L;l[[n]]<-.multiline_ledger(z$ledger);files<-c(files,part$data)}
        }
        ledger<-if(n)do.call(rbind,l)else data.frame()
        k<-k+1L;groups[[k]]<-list(day=g$day[1],stream=g$stream[1],listed=nrow(g),finished=FALSE,ledger=ledger,files=files)
      }
      if(summarize)groups[[k]]<-.multi_summary(list(groups=list(groups[[k]])))
    }
  }
  if(summarize){
    summary<-do.call(rbind,groups);if(is.null(summary))summary<-data.frame()
    row.names(summary)<-NULL
    return(list(plans=plans,summary=summary))
  }
  list(plans=plans,groups=groups)
}
gdelt_multi_files <- function(output_dir,include_partial=FALSE){
  .require_multi(output_dir)
  if(!include_partial)return(gdelt_files(output_dir))
  z<-.multi_collect(output_dir)
  as.character(unlist(lapply(z$groups,function(g)g$files),use.names=FALSE))
}
gdelt_multi_coverage <- function(output_dir,detail=FALSE) {
  if(detail).multi_summary(.multi_collect(output_dir),TRUE) else .multi_collect(output_dir,summarize=TRUE)$summary
}
.multi_summary <- function(z,detail=FALSE){
  l<-list();n<-0L
  for(g in z$groups){
    if(!nrow(g$ledger))next
    if(detail){n<-n+1L;l[[n]]<-g$ledger;next}
    for(q in split(g$ledger,g$ledger$query_id)){
      n<-n+1L;l[[n]]<-data.frame(day=g$day,stream=g$stream,query_id=q$query_id[1],listed_files=g$listed,files=nrow(q),bytes=sum(q$bytes),rows=sum(q$rows),matches=sum(q$matches),malformed=sum(q$malformed),invalid_utf8=sum(q$invalid_utf8),multiline_records=.known_sum(q$multiline_records),multiline_extra_lines=.known_sum(q$multiline_extra_lines),multiline_audited_files=sum(!is.na(q$multiline_records)),raw_audited_files=sum(q$raw_stream_audited%in%TRUE),finalized=g$finished,
        slot_complete=identical(sort(substr(q$name,1,14)),paste0(g$day,sprintf("%02d%02d00",rep(0:23,each=4),rep(c(0,15,30,45),24)))),stringsAsFactors=FALSE)
    }
  }
  if(!n)return(data.frame())
  d<-do.call(rbind,l);row.names(d)<-NULL;d
}
gdelt_multi_daily <- function(output_dir){
  cfg<-.require_multi(output_dir);z<-.multi_collect(output_dir,summarize=TRUE)
  days<-format(seq(as.Date(cfg$from),as.Date(cfg$to),by="day"),"%Y%m%d")
  grid<-expand.grid(day=days,stream=cfg$streams,query_id=names(cfg$queries),stringsAsFactors=FALSE)
  listed<-rep(NA_integer_,nrow(grid))
  for(plan in z$plans){
    hit<-grid$day>=format(as.Date(plan$from),"%Y%m%d")&grid$day<=format(as.Date(plan$to),"%Y%m%d")
    listed[hit]<-0L
    if(nrow(plan$catalog)){
      counts<-table(paste(plan$catalog$day,plan$catalog$stream,sep="_"));key<-paste(grid$day[hit],grid$stream[hit],sep="_")
      v<-as.integer(counts[key]);v[is.na(v)]<-0L;listed[hit]<-v
    }
  }
  grid$listed_files<-listed
  c<-z$summary
  if(nrow(c)){c$listed_files<-NULL;grid<-merge(grid,c,by=c("day","stream","query_id"),all.x=TRUE)}else{for(n in c("files","bytes","rows","matches","malformed","invalid_utf8","multiline_records","multiline_extra_lines","multiline_audited_files","raw_audited_files"))grid[[n]]<-NA_real_;grid$slot_complete<-NA;grid$finalized<-NA}
  grid$observed_files<-ifelse(is.na(grid$files),0,grid$files)
  grid$finalized<-!is.na(grid$finalized)&grid$finalized
  grid$complete<-grid$finalized&!is.na(grid$slot_complete)&grid$slot_complete&!is.na(grid$malformed)&grid$malformed==0
  failed<-character()
  log<-file.path(output_dir,"errors.csv")
  if(file.exists(log)){e<-utils::read.csv(log,colClasses="character");failed<-paste(e$day,e$stream,sep="_")}
  key<-paste(grid$day,grid$stream,sep="_")
  grid$status<-ifelse(grid$complete,"complete",ifelse(grid$finalized,"partial_source_coverage",ifelse(is.na(grid$listed_files),"catalog_not_loaded",ifelse(grid$listed_files==0,"not_listed",ifelse(key%in%failed,"interrupted",ifelse(grid$observed_files>0,"checkpointed","unprocessed"))))))
  grid$observed_share<-ifelse(!is.na(grid$rows)&grid$rows>0,grid$matches/grid$rows,NA_real_)
  grid$full_day_matches<-ifelse(grid$complete,grid$matches,NA_real_)
  grid$full_day_share<-ifelse(grid$complete,grid$observed_share,NA_real_)
  grid[order(grid$day,grid$stream,grid$query_id),,drop=FALSE]
}
