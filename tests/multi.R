library(gdeltResearch)
ns<-asNamespace("gdeltResearch");e<-new.env(parent=parent.env(ns))
for(nm in ls(ns,all.names=TRUE)){
 if(startsWith(nm,".__"))next
 val<-get(nm,envir=ns,inherits=FALSE)
 if(is.function(val)&&identical(environment(val),ns))environment(val)<-e
 assign(nm,val,envir=e)
}
stopifnot(identical(environment(gdelt_search_multi),ns))
fixture_dir<-tempfile("multi-fixtures-");dir.create(fixture_dir)
utils::unzip(file.path("fixtures","outage.zip"),exdir=fixture_dir)
fixtures<-file.path(fixture_dir,"fixtures")
g<-e$.parse_index(readLines(file.path(fixture_dir,"manifest.txt")),"eng");g<-g[grepl("^202506140[0-1]",g$name)|grepl("^202507020[3-4]",g$name),];row.names(g)<-NULL
# 8 on each side of the known simulated gap.
stopifnot(nrow(g)==16)
queries<-list(harbor=list(terms=c("Sample Harbor","Example Researcher"),fields=c("V2Persons","V2Organizations"),mode="all"),jane=list(terms="Jane Example",fields="V2Persons"),overlap=list(terms="Sample Harbor",fields="V2Organizations"),none=list(terms="UNMATCHEDTOKEN",fields="V2Persons"))
cols<-c("GKGRECORDID","DATE","DocumentIdentifier","V2Persons","V2Organizations")
state<-new.env();state$fail<-TRUE;state$seen<-character()
e$.download_batch<-function(g,paths,retries,timeout){
 if(state$fail&&any(g$name=="20250614003000.gkg.csv.zip")) stop("Simulated interruption")
 stopifnot(all(mapply(function(src,dst) file.copy(src,dst,overwrite=TRUE),file.path(fixtures,g$name),paths)),all(file.info(paths)$size==g$bytes),all(unname(tools::md5sum(paths))==g$md5))
 state$seen<-c(state$seen,g$name);invisible(paths)
}
args<-list(from="2025-06-14",to="2025-07-02",queries=queries,table="gkg",columns=cols,streams="eng",catalog=g,delay=0,workers=2L,continue_on_error=TRUE)
out<-tempfile("multi-")
a<-suppressWarnings(do.call(e$gdelt_search_multi,c(args,list(output_dir=out))))
stopifnot(a$failed_groups==1,length(state$seen)==10L)
before<-e$gdelt_multi_daily(out);print(before[before$day%in%c("20250614","20250615","20250702"),c("day","query_id","listed_files","observed_files","rows","matches","status","full_day_matches")])
stopifnot(all(before$observed_files[before$day=="20250614"]==2),all(before$status[before$day=="20250614"]=="interrupted"),all(before$status[before$day=="20250615"]=="not_listed"),all(is.na(before$matches[before$day=="20250615"])),length(e$gdelt_files(out))==1L,length(e$gdelt_multi_files(out,TRUE))==3L)
# Simulate receipts created by 0.2.1 while leaving actual checkpoint
# data and checksums intact. The corrected reader must reuse these sources.
for(fold in c("coverage","checkpoints")){
  receipts<-list.files(file.path(out,fold),pattern="\\.rds$",recursive=TRUE,full.names=TRUE)
  for(f in receipts){old<-readRDS(f);old$ledger$multiline_records<-NULL;old$ledger$multiline_extra_lines<-NULL;old$ledger$raw_stream_audited<-NULL;saveRDS(old,f)}
}
state$fail<-FALSE;state$seen<-character()
b<-do.call(e$gdelt_search_multi,c(args,list(output_dir=out)))
stopifnot(b$failed_groups==0,b$transfer$network_files==6,b$transfer$reused_files==10,length(state$seen)==6L,all(startsWith(state$seen,"20250614")),length(e$gdelt_multi_files(out,TRUE))==2L)
stopifnot(sum(b$coverage$raw_audited_files[b$coverage$query_id=="harbor"])==6L)
stopifnot(sum(b$coverage$multiline_audited_files[b$coverage$query_id=="harbor"])==6L)
stopifnot(b$progress$total_files==16,b$progress$completed_files==16,b$progress$total_bytes==sum(g$bytes),b$progress$completed_bytes==sum(g$bytes))
z<-e$gdelt_multi_daily(out)
stopifnot(all(z$status[z$day%in%c("20250614","20250702")]=="partial_source_coverage"),all(is.na(z$full_day_matches)),all(z$matches[z$query_id=="none"&z$observed_files>0]==0))
readset<-function(out){
  x<-do.call(rbind,lapply(e$gdelt_files(out),function(f)read.csv(f,colClasses="character",na.strings=NULL,check.names=FALSE,fileEncoding="UTF-8")));row.names(x)<-NULL;x
}
multi<-readset(out)
# Source parsing errors are quarantined while the remaining sources run.
orig_scan<-e$.multi_scan_part; state$scan_fail<-TRUE
e$.multi_scan_part<-function(src,row,queries,columns,out,chunk_rows,strict){
  if(state$scan_fail&&row$name=="20250614003000.gkg.csv.zip")stop("Simulated malformed source")
  orig_scan(src,row,queries,columns,out,chunk_rows,strict)
}
quarantine<-tempfile("quarantine-")
qa<-suppressWarnings(do.call(e$gdelt_search_multi,c(args,list(output_dir=quarantine))))
qd<-e$gdelt_daily(quarantine)
stopifnot(qa$failed_groups==1L,all(qd$observed_files[qd$day=="20250614"]==7L),all(!qd$finalized[qd$day=="20250614"]),all(qd$observed_files[qd$day=="20250702"]==8L))
state$scan_fail<-FALSE;state$seen<-character()
qb<-do.call(e$gdelt_search_multi,c(args,list(output_dir=quarantine)))
stopifnot(qb$failed_groups==0,qb$transfer$network_files==1L,qb$transfer$reused_files==15L,identical(readset(quarantine),multi))
e$.multi_scan_part<-orig_scan
unlink(quarantine,recursive=TRUE)
for(id in names(queries)){
 q<-queries[[id]]
 single<-do.call(e$gdelt_search,c(list(from="2025-06-14",to="2025-07-02",table="gkg",streams="eng",catalog=g,columns=cols,output_dir=tempfile(),delay=0,workers=1L),q))
 aa<-readset(single$output_dir);bb<-multi[multi$.query_id==id,setdiff(names(multi),".query_id"),drop=FALSE];row.names(bb)<-NULL
 stopifnot(identical(aa,bb));unlink(single$output_dir,recursive=TRUE)
}
# Full raw cache fits fixture, second query run needs no upstream transfers.
cache<-tempfile("zipcache-")
state$seen<-character()
cc<-do.call(e$gdelt_search_multi,c(args,list(output_dir=tempfile(),raw_cache_dir=cache,cache_max_gb=.001)))
stopifnot(length(state$seen)==16L)
state$seen<-character()
dd<-do.call(e$gdelt_search_multi,c(args,list(output_dir=tempfile(),raw_cache_dir=cache,cache_max_gb=.001)))
stopifnot(length(state$seen)==0L,dd$transfer$cache_files==16,dd$transfer$network_files==0,identical(readset(cc$output_dir),readset(dd$output_dir)))
managed<-file.path(cache,"gdeltResearch-zip-cache")
writeLines("not a ZIP",file.path(managed,"do_not_delete.txt"))
state$seen<-character()
ee<-do.call(e$gdelt_search_multi,c(args,list(output_dir=tempfile(),raw_cache_dir=cache,cache_max_gb=.000001)))
size<-sum(file.info(list.files(managed,pattern=e$.source_pattern,full.names=TRUE))$size)
stopifnot(size<=1000,file.exists(file.path(managed,"do_not_delete.txt")),identical(readset(cc$output_dir),readset(ee$output_dir)))
cat("PASS: multiquery exact record parity; one failed-file group resumed with 6 missing sources; cache hit avoided 16 transfers; capped cache bytes:",size,"\n")

# Optional Arrow round trip preserves per-query identifier and selected columns.
if(requireNamespace("arrow",quietly=TRUE)){
 p<-tempfile()
 e$gdelt_parquet(out,p)
 fs<-list.files(p,pattern="\\.parquet$",recursive=TRUE,full.names=TRUE)
 x<-do.call(rbind,lapply(fs,function(f)as.data.frame(arrow::read_parquet(f))))
 row.names(x)<-NULL
 stopifnot(identical(x,multi))
 unlink(p,recursive=TRUE)
}
unlink(c(fixture_dir,cache,out,cc$output_dir,dd$output_dir,ee$output_dir),recursive=TRUE)
