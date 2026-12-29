.base <- "https://data.gdeltproject.org/gdeltv2/"
.index <- c(eng="masterfilelist.txt", translation="masterfilelist-translation.txt")
.latest <- c(eng="lastupdate.txt", translation="lastupdate-translation.txt")
.tables <- c(events="export.CSV", mentions="mentions.CSV", gkg="gkg.csv")
.source_pattern <- "^([0-9]{14})(\\.translation)?\\.(export\\.CSV|mentions\\.CSV|gkg\\.csv)\\.zip$"

# Field order follows GDELT 2.0 Event and GKG 2.1 codebooks. Preserve codes as text.
gdelt_schema <- function(table=c("gkg","events","mentions")) {
  table <- match.arg(table)
  if (table=="gkg") return(c("GKGRECORDID","DATE","SourceCollectionIdentifier","SourceCommonName","DocumentIdentifier","Counts","V2Counts","Themes","V2Themes","Locations","V2Locations","Persons","V2Persons","Organizations","V2Organizations","V2Tone","Dates","GCAM","SharingImage","RelatedImages","SocialImageEmbeds","SocialVideoEmbeds","Quotations","AllNames","Amounts","TranslationInfo","Extras"))
  if (table=="mentions") return(c("GLOBALEVENTID","EventTimeDate","MentionTimeDate","MentionType","MentionSourceName","MentionIdentifier","SentenceID","Actor1CharOffset","Actor2CharOffset","ActionCharOffset","InRawText","Confidence","MentionDocLen","MentionDocTone","MentionDocTranslationInfo","Extras"))
  actor <- c("Code","Name","CountryCode","KnownGroupCode","EthnicCode","Religion1Code","Religion2Code","Type1Code","Type2Code","Type3Code")
  geo <- c("_Type","_FullName","_CountryCode","_ADM1Code","_ADM2Code","_Lat","_Long","_FeatureID")
  c("GLOBALEVENTID","SQLDATE","MonthYear","Year","FractionDate",paste0("Actor1",actor),paste0("Actor2",actor),"IsRootEvent","EventCode","EventBaseCode","EventRootCode","QuadClass","GoldsteinScale","NumMentions","NumSources","NumArticles","AvgTone",paste0("Actor1Geo",geo),paste0("Actor2Geo",geo),paste0("ActionGeo",geo),"DATEADDED","SOURCEURL")
}
.date <- function(x) {
  d <- as.Date(x)
  if(length(d)!=1L || is.na(d)) stop("A single valid ISO date is required.",call.=FALSE)
  d
}
.bounds <- function(from,to) {
  x <- .date(from); y <- .date(to)
  if(x>y) stop("from must not be after to.",call.=FALSE)
  c(from=format(x,"%Y%m%d"),to=format(y,"%Y%m%d"))
}
.dir <- function(x) { dir.create(x,recursive=TRUE,showWarnings=FALSE); if(!dir.exists(x)) stop("Cannot create directory: ",x,call.=FALSE); normalizePath(x,winslash="/",mustWork=TRUE) }
.empty_catalog <- function() data.frame(day=character(), stream=character(), table=character(), name=character(), bytes=double(), md5=character(), url=character(), stringsAsFactors=FALSE)

# Stop on a detectable access refusal or rate-limit signal. download.file()
# exposes HTTP errors as warnings/errors rather than a portable status field.
# Treat an unspecified HTTP error conservatively; do not loop around it.
.http_blocked <- function(messages) {
  x <- paste(messages, collapse="\n")
  grepl(paste0("(?i)\\b(?:401[[:space:]]+Unauthorized|403[[:space:]]+Forbidden|",
               "429[[:space:]]+Too[[:space:]]+Many[[:space:]]+Requests|",
               "Too[[:space:]]+Many[[:space:]]+Requests|HTTP[[:space:]]+response[[:space:]]+code[[:space:]]+said[[:space:]]+error)\\b",
               "|\\bHTTP(?:/[0-9.]+)?(?:[[:space:]]+(?:status(?:[[:space:]]+code)?(?:[[:space:]]+was)?|error|returned))?[[:space:][:punct:]]*(?:401|403|429)\\b"),
        x, perl=TRUE)
}
.http_permanent <- function(messages) {
  grepl("(?i)\\bHTTP(?:/[0-9.]+)?(?:[[:space:]]+(?:status(?:[[:space:]]+code)?(?:[[:space:]]+was)?|error|returned))?[[:space:][:punct:]]*4[0-9]{2}\\b",
        paste(messages,collapse="\n"),perl=TRUE)
}
.network_stop <- function(messages) {
  stop(structure(list(message=paste0(
    "GDELT access refused or rate-limited; acquisition stopped without retry. ",
    "Wait for the provider's limit to reset and check its access conditions before resuming. ",
    paste(messages,collapse="; ")),call=NULL),
    class=c("gdelt_network_stop","error","condition")))
}
.download_file <- function(url,path) utils::download.file(url,path,mode="wb",method="libcurl",quiet=TRUE)
.attempt_download <- function(url,path) {
  notes <- character()
  status <- tryCatch(withCallingHandlers(.download_file(url,path),
    warning=function(w){notes<<-c(notes,conditionMessage(w));invokeRestart("muffleWarning")}),
    error=function(e){notes<<-c(notes,conditionMessage(e));NULL})
  if(.http_blocked(notes)){
    unlink(path)
    .network_stop(notes)
  }
  list(status=status,notes=notes,permanent=.http_permanent(notes))
}
.download_limits <- function(retries,timeout) {
  if(!is.numeric(retries)||length(retries)!=1L||is.na(retries)||!is.finite(retries)||
     retries!=floor(retries)||retries<1||retries>10)
    stop("retries must be a positive whole number at most 10.",call.=FALSE)
  if(!is.numeric(timeout)||length(timeout)!=1L||is.na(timeout)||!is.finite(timeout)||timeout<=0)
    stop("timeout must be positive and finite.",call.=FALSE)
}
.download <- function(url,path,retries=3L,timeout=300,expected=NULL,md5=NULL) {
  .download_limits(retries,timeout)
  old <- options(timeout=max(getOption("timeout",60),timeout)); on.exit(options(old),add=TRUE)
  for (i in seq_len(retries)) {
    unlink(path)
    a <- .attempt_download(url,path)
    res <- tryCatch({
      if(!identical(as.integer(a$status),0L) || !file.exists(path) || file.info(path)$size<1)
        stop(if(length(a$notes)) paste(a$notes,collapse="; ") else "empty or failed transfer")
      if(!is.null(expected) && file.info(path)$size!=expected) stop("size mismatch")
      if(!is.null(md5) && tolower(unname(tools::md5sum(path)))!=tolower(md5)) stop("MD5 mismatch")
      TRUE
    },error=function(e) conditionMessage(e))
    if(isTRUE(res)) return(invisible(path))
    unlink(path)
    if(a$permanent)break
    if(i<retries) Sys.sleep(min(2^i,30))
  }
  stop("Download failed: ",url," (",res,")",call.=FALSE)
}

# Libcurl accepts vectors of URLs and destinations. Bound the outstanding
# requests by the caller's batch size; validate every transfer independently.
.download_batch <- function(g,paths,retries,timeout) {
  .download_limits(retries,timeout)
  if(nrow(g)==1L) {
    .download(g$url,paths,retries,timeout,g$bytes,g$md5)
    return(invisible(paths))
  }
  old<-options(timeout=max(getOption("timeout",60),timeout));on.exit(options(old),add=TRUE)
  unlink(paths)
  a <- .attempt_download(g$url,paths)
  info<-file.info(paths)$size
  ok<-!is.na(info) & info==g$bytes
  if(any(ok)) ok[ok]<-tolower(unname(tools::md5sum(paths[ok])))==tolower(g$md5[ok])
  ok[is.na(ok)]<-FALSE
  if(any(!ok)&&a$permanent)
    stop("Download batch encountered a non-retryable HTTP response: ",paste(a$notes,collapse="; "),call.=FALSE)
  for(i in which(!ok)) .download(g$url[i],paths[i],retries,timeout,g$bytes[i],g$md5[i])
  invisible(paths)
}

.parse_index <- function(lines,stream) {
  x <- trimws(lines)
  # Known malformed placeholders contain only a folder URL, not a file.
  placeholder <- x %in% c(.base,sub("https:","http:",.base))
  x <- x[nzchar(x) & !placeholder]
  if(!length(x)) return(.empty_catalog())
  sp <- strsplit(x,"[[:space:]]+")
  if(any(lengths(sp)!=3L)) stop("Unexpected record in GDELT index.",call.=FALSE)
  m <- matrix(unlist(sp,use.names=FALSE),ncol=3,byrow=TRUE)
  name <- basename(m[,3]); expected <- paste0(.base,name)
  if(any(!grepl(.source_pattern,name)) || any(!m[,3] %in% c(expected,sub("https:","http:",expected)))) stop("Unexpected source name or URL in GDELT index.",call.=FALSE)
  if(any(grepl(".translation.",name,fixed=TRUE)!=(stream=="translation"))) stop("Unexpected stream in index.",call.=FALSE)
  if(any(!grepl("^[0-9]+$",m[,1])) || any(!grepl("^[a-fA-F0-9]{32}$",m[,2]))) stop("Invalid size or MD5 in GDELT index.",call.=FALSE)
  type <- sub(.source_pattern,"\\3",name)
  data.frame(day=substr(name,1,8),stream=stream,table=names(.tables)[match(type,.tables)],name=name,bytes=as.numeric(m[,1]),md5=tolower(m[,2]),url=expected,stringsAsFactors=FALSE)
}
.cache_index <- function(stream,cache_dir,refresh,retries,timeout) {
  path <- file.path(.dir(cache_dir),.index[[stream]])
  if(!file.exists(path) || refresh) {
    tmp <- tempfile(tmpdir=dirname(path)); on.exit(unlink(tmp),add=TRUE)
    .download(paste0(.base,.index[[stream]]),tmp,retries,timeout)
    if(file.exists(path)) unlink(path)
    if(!file.rename(tmp,path)) stop("Cannot save cached index.",call.=FALSE)
  }
  path
}
.read_index <- function(path,stream,bounds,tables) {
  con <- file(path,"rt",encoding="UTF-8");on.exit(close(con),add=TRUE)
  chunks <- list(); k <- 0L
  repeat {
    x <- readLines(con,n=20000L,warn=FALSE)
    if(!length(x)) break
    z <- .parse_index(x,stream)
    z <- z[z$day>=bounds[[1L]] & z$day<=bounds[[2L]] & z$table %in% tables,,drop=FALSE]
    if(nrow(z)) { k <- k+1L; chunks[[k]] <- z }
  }
  if(!k) return(.empty_catalog())
  do.call(rbind,chunks)
}
.check_catalog <- function(x) {
  if(!is.data.frame(x) || !all(names(.empty_catalog()) %in% names(x))) stop("Invalid catalog columns.",call.=FALSE)
  x <- x[,names(.empty_catalog()),drop=FALSE]
  if(nrow(x)) {
    if(anyNA(x) || any(!grepl(.source_pattern,x$name)) || any(x$url!=paste0(.base,x$name)) || any(!grepl("^[a-fA-F0-9]{32}$",x$md5)) || any(!is.finite(x$bytes) | x$bytes<=0)) stop("Invalid catalog records.",call.=FALSE)
    parsed <- .parse_index(paste(format(x$bytes,scientific=FALSE,trim=TRUE),x$md5,x$url),x$stream)
    if(any(parsed$day!=x$day | parsed$table!=x$table | !x$stream %in% names(.index))) stop("Catalog metadata conflict.",call.=FALSE)
    dup <- duplicated(x$name) | duplicated(x$name,fromLast=TRUE)
    if(any(dup)) for(n in unique(x$name[dup])) {
      y <- x[x$name==n,,drop=FALSE]
      if(nrow(unique(y))>1L) stop("Conflicting duplicate catalog entry: ",n,call.=FALSE)
    }
    x <- x[!duplicated(x$name),,drop=FALSE]
    x <- x[order(x$day,x$stream,x$table,x$name),,drop=FALSE];row.names(x)<-NULL
  }
  x
}

gdelt_catalog <- function(from,to,tables=c("events","mentions","gkg"),streams=c("eng","translation"),cache_dir=file.path(tempdir(),"gdeltResearch"),refresh=FALSE,retries=3L,timeout=300) {
  b <- .bounds(from,to); tables <- match.arg(tables,names(.tables),several.ok=TRUE); streams <- match.arg(streams,names(.index),several.ok=TRUE)
  out <- lapply(unique(streams),function(s) .read_index(.cache_index(s,cache_dir,refresh,retries,timeout),s,b,tables))
  .check_catalog(do.call(rbind,out))
}
gdelt_latest <- function(tables=c("events","mentions","gkg"),streams=c("eng","translation"),retries=3L,timeout=60) {
  streams <- match.arg(streams,names(.index),several.ok=TRUE);tables<-match.arg(tables,names(.tables),several.ok=TRUE)
  o<-lapply(unique(streams),function(s){ f<-tempfile();on.exit(unlink(f));.download(paste0(.base,.latest[[s]]),f,retries,timeout);.parse_index(readLines(f,warn=FALSE),s) })
  x<-.check_catalog(do.call(rbind,o));x[x$table %in% tables,,drop=FALSE]
}
.year_ranges <- function(from,to) {
  from <- .date(from);to <- .date(to);.bounds(from,to)
  ys <- seq.int(as.integer(format(from,"%Y")),as.integer(format(to,"%Y")))
  lapply(ys,function(y)c(as.character(max(from,as.Date(sprintf("%04d-01-01",y)))),as.character(min(to,as.Date(sprintf("%04d-12-31",y))))))
}
# Read each manifest only once. Partition validated matching records on disk,
# then assemble one year's catalog at a time (no full 9-year catalog in RAM).
.annual_catalogs <- function(from,to,tables,streams,cache_dir,refresh,retries,timeout,years,handler) {
  bounds <- .bounds(from,to)
  tmp <- .dir(tempfile("gdelt-index-")); on.exit(unlink(tmp,recursive=TRUE),add=TRUE)
  chunks <- stats::setNames(vector("list",length(years)),years); k <- 0L
  for(stream in unique(streams)){
    path <- .cache_index(stream,cache_dir,refresh,retries,timeout)
    con <- file(path,"rt",encoding="UTF-8")
    tryCatch(repeat{
      lines <- readLines(con,n=20000L,warn=FALSE)
      if(!length(lines))break
      z <- .parse_index(lines,stream)
      z <- z[z$day>=bounds[1L]&z$day<=bounds[2L]&z$table%in%tables&substr(z$day,1L,4L)%in%years,,drop=FALSE]
      if(nrow(z))for(yr in unique(substr(z$day,1L,4L))){
        k <- k+1L; f <- file.path(tmp,paste0(k,".rds"))
        saveRDS(z[substr(z$day,1L,4L)==yr,,drop=FALSE],f,compress=FALSE)
        chunks[[yr]] <- c(chunks[[yr]],f)
      }
    },finally=close(con))
  }
  for(yr in years){
    fs <- chunks[[yr]]
    x <- if(length(fs)) .check_catalog(do.call(rbind,lapply(fs,readRDS))) else .empty_catalog()
    handler(yr,x)
    if(length(fs))unlink(fs)
  }
  invisible(NULL)
}
gdelt_plan <- function(from,to,tables=c("events","mentions","gkg"),streams=c("eng","translation"),cache_dir=file.path(tempdir(),"gdeltResearch"),refresh=FALSE) {
  tables<-match.arg(tables,names(.tables),several.ok=TRUE);streams<-match.arg(streams,names(.index),several.ok=TRUE)
  rr<-.year_ranges(from,to); years<-vapply(rr,function(x)substr(x[1L],1L,4L),character(1))
  summaries<-list()
  .annual_catalogs(from,to,tables,streams,cache_dir,refresh,3L,300,years,function(yr,x){
    if(nrow(x))summaries[[yr]]<<-stats::aggregate(list(files=rep(1,nrow(x)),bytes=x$bytes),list(stream=x$stream,table=x$table),sum)
  })
  z<-do.call(rbind,summaries)
  if(is.null(z))return(data.frame(stream=character(),table=character(),files=integer(),bytes=double(),GB=double()))
  z<-stats::aggregate(z[c("files","bytes")],z[c("stream","table")],sum);z$GB<-z$bytes/1e9;z
}
gdelt_estimate <- function(from,to,benchmark_bytes,benchmark_seconds,tables="gkg",streams="eng",cache_dir=file.path(tempdir(),"gdeltResearch"),refresh=FALSE){
  for(v in list(benchmark_bytes,benchmark_seconds))if(!is.numeric(v)||length(v)!=1L||!is.finite(v)||v<=0)stop("Benchmark bytes and seconds must be positive finite numbers.",call.=FALSE)
  p<-gdelt_plan(from,to,tables,streams,cache_dir,refresh)
  p$estimated_seconds<-p$bytes*benchmark_seconds/benchmark_bytes
  p$estimated_hours<-p$estimated_seconds/3600
  p$estimated_days<-p$estimated_seconds/86400
  p
}

.default_fields <- function(table) switch(table,gkg=c("Persons","V2Persons","Organizations","V2Organizations","AllNames","Themes","V2Themes","Locations","V2Locations"),events=c("Actor1Name","Actor2Name","Actor1CountryCode","Actor2CountryCode","ActionGeo_FullName","EventCode"),mentions="MentionIdentifier")
.query <- function(table,terms,fields,mode,regex,filters,columns) {
  schema<-gdelt_schema(table);if(is.null(fields)) fields<-.default_fields(table);if(is.null(columns)) columns<-schema
  if(!length(columns)||anyDuplicated(columns)||!all(c(fields,columns,names(filters))%in%schema)) stop("Unknown or duplicate schema field; see gdelt_schema().",call.=FALSE)
  if(length(terms) && (!is.character(terms)||anyNA(terms)||any(!nzchar(terms))||!length(fields))) stop("terms must contain nonempty strings and fields must be specified.",call.=FALSE)
  if(length(filters) && (is.null(names(filters))||any(!nzchar(names(filters)))||anyDuplicated(names(filters))||any(!vapply(filters,function(x)is.character(x)&&length(x)>0&&!anyNA(x),logical(1))))) stop("filters must be a named list of nonempty character vectors.",call.=FALSE)
  if(isTRUE(regex) && length(terms)) for(t in terms) tryCatch(grepl(t,"",perl=TRUE),error=function(e)stop("Invalid regex: ",t,call.=FALSE))
  list(table=table,terms=as.character(terms),fields=unique(fields),mode=mode,regex=isTRUE(regex),filters=filters,columns=columns)
}
.match_rows <- function(m,q) {
  keep<-rep(TRUE,nrow(m))
  if(length(q$terms)) {
    values<-lapply(q$fields,function(f) m[,f])
    patterns<-if(q$regex) q$terms else paste0("(*UTF)(*UCP)\\Q",gsub("\\E","\\E\\\\E\\Q",enc2utf8(q$terms),fixed=TRUE),"\\E")
    # Literal OR can be evaluated by one alternation per field. Keep arbitrary
    # regex and all-term matching unchanged (regex backreferences may differ).
    if(!q$regex && q$mode=="any" && length(patterns)>1L){
      bodies<-substring(patterns,nchar("(*UTF)(*UCP)")+1L)
      patterns<-paste0("(*UTF)(*UCP)(?:",paste(bodies,collapse="|"),")")
    }
    hit <- lapply(patterns,function(term){
      found<-rep(FALSE,nrow(m));for(a in values) {
        h<-grepl(term,a,ignore.case=TRUE,perl=TRUE)
        found<-found|h
      };found
    })
    keep<-Reduce(if(q$mode=="all") `&` else `|`,hit)
  }
  if(length(q$filters)) for(f in names(q$filters)) keep<-keep & (m[,f] %in% q$filters[[f]])
  keep
}
.csv_rows <- function(d,out) {
  if(!nrow(d)) return(invisible(NULL))
  quoted<-lapply(d,function(v) paste0('"',gsub('"','""',enc2utf8(v),fixed=TRUE,useBytes=TRUE),'"'))
  writeLines(do.call(paste,c(quoted,list(sep=","))),out,useBytes=TRUE)
}
# Some unz/readLines combinations interpret a literal 0xff byte as EOF.
# Read source members as bounded raw blocks instead; split only on LF and
# normalize CRLF, so invalid UTF-8 remains visible to the row-level audit.
.raw_line_reader <- function(con,block_bytes=4L*1024L*1024L){
  carry<-raw();queue<-character();done<-FALSE
  convert<-function(bytes,terminated){
    if(any(bytes==as.raw(0L)))stop("NUL byte in source TSV; cannot safely represent it as an R string.",call.=FALSE)
    txt<-rawToChar(bytes)
    if(terminated){
      z<-strsplit(txt,"\n",fixed=TRUE,useBytes=TRUE)[[1L]]
      if(!length(z)&&length(bytes))z<-""
    }else z<-txt
    z<-sub("\r$","",z,perl=TRUE,useBytes=TRUE)
    Encoding(z)<-"UTF-8";z
  }
  function(n){
    repeat{
      if(length(queue)){
        take<-min(length(queue),n);out<-queue[seq_len(take)]
        queue<<-if(take<length(queue))queue[seq.int(take+1L,length(queue))] else character()
        return(out)
      }
      if(done)return(character())
      b<-readBin(con,"raw",n=block_bytes)
      if(!length(b)){
        done<<-TRUE
        if(length(carry)){queue<<-convert(carry,FALSE);carry<<-raw()}
        next
      }
      bytes<-c(carry,b)
      lf<-which(bytes==as.raw(10L))
      if(!length(lf)){
        if(length(bytes)>64*1024^2)stop("Source has an unterminated physical line exceeding the 64 MiB limit.",call.=FALSE)
        carry<<-bytes;next
      }
      end<-lf[length(lf)]
      carry<<-if(end<length(bytes))bytes[seq.int(end+1L,length(bytes))] else raw()
      queue<<-convert(bytes[seq_len(end)],TRUE)
    }
  }
}
# A source GKG Extras PAGE_* element can contain physical line breaks.
# Accept only tab-free continuations after a structurally valid GKG record
# whose final field contains an unclosed PAGE_* element and whose last
# continuation closes that same element, optionally followed by complete
# PAGE_* elements. Never guess other broken TSV rows.
.gkg_logical_lines <- function(line,eof,width=27L){
  carry<-character(); repaired<-0L; extra<-0L
  if(!length(line))return(list(lines=line,carry=carry,repaired=repaired,extra=extra))
  tab<-grepl("\t",line,fixed=TRUE,useBytes=TRUE)
  if(!eof){
    start<-if(any(tab))max(which(tab)) else 1L
    pending<-line[seq.int(start,length(line))]
    # Limit unresolved continuation buffering; unusual wider damage goes
    # through the ordinary strict/malformed path instead of growing RAM.
    if(length(pending)<=64L){
      carry<-pending
      keep<-seq_len(start-1L);line<-line[keep];tab<-tab[keep]
    }
  }
  if(length(line)&&any(!tab)){
    runs<-rle(!tab);ends<-cumsum(runs$lengths);starts<-ends-runs$lengths+1L
    drop<-rep(FALSE,length(line))
    for(k in which(runs$values)){
      i<-starts[k];j<-ends[k]
      if(i<=1L||j-i+1L>63L)next
      f<-strsplit(line[i-1L],"\t",fixed=TRUE,useBytes=TRUE)[[1L]]
      if(length(f)!=width||!grepl("^[0-9]{14}-[Tt]?[0-9]+$",f[1L],perl=TRUE,useBytes=TRUE))next
      mat<-regmatches(f[width],regexec("<(PAGE_[A-Z0-9_]+)>[^<]*$",f[width],perl=TRUE,useBytes=TRUE))[[1L]]
      if(length(mat)!=2L)next
      # The matching close tag may be followed by other complete PAGE_*
      # elements in the same continuation, e.g. publication time and AMP URL.
      # Require every trailing element to have a matching closing tag.
      continuation<-line[seq.int(i,j)];Encoding(continuation)<-"bytes"
      tail<-paste(continuation,collapse="\n")
      close<-paste0("</",mat[2L],">[[:space:]]*(?:<(PAGE_[A-Z0-9_]+)>[^<]*</\\1>[[:space:]]*)*$")
      if(!grepl(close,tail,perl=TRUE,useBytes=TRUE))next
      parts<-line[seq.int(i-1L,j)];Encoding(parts)<-"bytes"
      line[i-1L]<-paste(parts,collapse="\n")
      drop[seq.int(i,j)]<-TRUE;repaired<-repaired+1L;extra<-extra+(j-i+1L)
    }
    line<-line[!drop]
  }
  list(lines=line,carry=carry,repaired=repaired,extra=extra)
}
.multiline_ledger <- function(l){
  for(n in c("multiline_records","multiline_extra_lines","raw_stream_audited"))if(!n%in%names(l))l[[n]]<-rep(NA_real_,nrow(l))
  l
}
.known_sum <- function(x) if(all(is.na(x)))NA_real_ else sum(x,na.rm=TRUE)
.scan_blocks <- function(path,row,table,handler,chunk_rows=2000L,strict=TRUE) {
  schema<-gdelt_schema(table);n<-0;bad<-0;encoding_bad<-0;multiline<-0;extra_lines<-0
  z<-utils::unzip(path,list=TRUE);members<-z$Name[!grepl("/$",z$Name)]
  if(!length(members)) stop("Source ZIP has no member.",call.=FALSE)
  for(member in members) {
    # Do not let the system locale transcode source bytes. Mark valid strings
    # as UTF-8; escape only invalid source bytes, not entire lines.
    con<-unz(path,member,open="rb");carry<-character()
    len<-z$Length[match(member,z$Name)];if(!is.finite(len))len<-4L*1024L*1024L
    read_block<-.raw_line_reader(con,as.integer(max(1,min(4L*1024L*1024L,len))))
    tryCatch({repeat {
      block<-read_block(chunk_rows)
      eof<-!length(block)
      line<-c(carry,block);carry<-character()
      if(!length(line)) break
      if(table=="gkg"){
        logical<-.gkg_logical_lines(line,eof,length(schema))
        line<-logical$lines;carry<-logical$carry
        multiline<-multiline+logical$repaired;extra_lines<-extra_lines+logical$extra
        if(!length(line))next
      }
      n<-n+length(line)
      Encoding(line)<-"UTF-8"
      invalid<-!validUTF8(line);encoding_bad<-encoding_bad+sum(invalid)
      if(any(invalid)) line[invalid]<-iconv(line[invalid],from="UTF-8",to="UTF-8",sub="byte")
      if(anyNA(line)) stop("Unable to decode source bytes in ",row$name,call.=FALSE)
      # strsplit drops a final empty field; restore it without copying every
      # full TSV line to append a sentinel. Preserve exact width auditing.
      trailing<-endsWith(line,"\t")
      sp<-strsplit(line,"\t",fixed=TRUE,useBytes=TRUE)
      width<-length(schema)
      ok<-lengths(sp)+as.integer(trailing)==width;bad<-bad+sum(!ok)
      if(strict && any(!ok)) stop("Unexpected TSV column count in ",row$name,call.=FALSE)
      if(!any(ok)) next
      sp<-sp[ok]; trailing<-trailing[ok]
      m<-matrix("",nrow=length(sp),ncol=width,dimnames=list(NULL,schema))
      if(any(!trailing))m[!trailing,]<-matrix(unlist(sp[!trailing],use.names=FALSE),ncol=width,byrow=TRUE)
      if(any(trailing))m[trailing,seq_len(width-1L)]<-matrix(unlist(sp[trailing],use.names=FALSE),ncol=width-1L,byrow=TRUE)
      Encoding(m)<-"UTF-8"
      handler(m)
    }},finally=close(con))
  }
  list(rows=n,malformed=bad,invalid_utf8=encoding_bad,multiline_records=multiline,multiline_extra_lines=extra_lines)
}
.scan_zip <- function(path,row,q,out,chunk_rows=2000L,strict=TRUE) {
  matched<-0
  z<-.scan_blocks(path,row,q$table,function(m) {
    keep<-.match_rows(m,q);matched<<-matched+sum(keep)
    if(any(keep)) {
      d<-as.data.frame(m[keep,q$columns,drop=FALSE],stringsAsFactors=FALSE)
      d$.source_file<-row$name;d$.source_stream<-row$stream
      .csv_rows(d,out)
    }
  },chunk_rows,strict)
  data.frame(row,rows=z$rows,matches=matched,malformed=z$malformed,invalid_utf8=z$invalid_utf8,multiline_records=z$multiline_records,multiline_extra_lines=z$multiline_extra_lines,raw_stream_audited=TRUE,stringsAsFactors=FALSE)
}
.atomic_rds <- function(obj,path) { tmp<-paste0(path,".part");saveRDS(obj,tmp);if(file.exists(path)) stop("Refusing to overwrite ",path,call.=FALSE);if(!file.rename(tmp,path)) stop("Cannot write: ",path,call.=FALSE) }
.group_paths <- function(out,day,stream) {
  dir<-.dir(file.path(out,"data",stream,substr(day,1,4)))
  cov<-.dir(file.path(out,"coverage",stream,substr(day,1,4)))
  list(data=file.path(dir,paste0(day,".csv.gz")),receipt=file.path(cov,paste0(day,".rds")))
}
.run_group <- function(g,q,out,chunk_rows,strict,retries,timeout,delay,verify_existing,workers) {
  paths<-.group_paths(out,g$day[1],g$stream[1]); data<-paths$data;receipt<-paths$receipt;part<-paste0(data,".part");rpart<-paste0(receipt,".part")
  if(file.exists(data)&&file.exists(receipt)) {
    old<-readRDS(receipt)
    same<-identical(old$catalog,g) && file.info(data)$size==old$output_bytes
    if(!same || (verify_existing && unname(tools::md5sum(data))!=old$output_md5)) stop("Existing output differs from catalog or checksum: ",data,call.=FALSE)
    return(invisible(old))
  }
  if(file.exists(data)&&!file.exists(receipt)&&file.exists(rpart)) {
    old<-readRDS(rpart)
    if(identical(old$catalog,g)&&unname(tools::md5sum(data))==old$output_md5&&file.rename(rpart,receipt)) return(invisible(old))
  }
  if(file.exists(data)||file.exists(receipt)) stop("Unpaired existing output: ",data,call.=FALSE)
  unlink(c(part,rpart));on.exit({unlink(part);if(!file.exists(data))unlink(rpart)},add=TRUE)
  tmp<-.dir(tempfile(tmpdir=dirname(data)));on.exit(unlink(tmp,recursive=TRUE),add=TRUE)
  outcon<-gzfile(part,"wb",compression=9)
  ledger<-tryCatch({
    writeLines(paste0('"',paste(c(q$columns,".source_file",".source_stream"),collapse='","'),'"'),outcon,useBytes=TRUE)
    ledger<-vector("list",nrow(g))
    for(start in seq.int(1L,nrow(g),by=workers)) {
      ids<-seq.int(start,min(nrow(g),start+workers-1L))
      files<-file.path(tmp,g$name[ids])
      .download_batch(g[ids,,drop=FALSE],files,retries,timeout)
      for(j in seq_along(ids)) {
        i<-ids[j];ledger[[i]]<-.scan_zip(files[j],g[i,,drop=FALSE],q,outcon,chunk_rows,strict)
        unlink(files[j])
      }
      if(delay>0) Sys.sleep(delay)
    }
    ledger
  },finally=close(outcon))
  led<-do.call(rbind,ledger);row.names(led)<-NULL
  old<-list(catalog=g,ledger=led,output_bytes=file.info(part)$size,output_md5=unname(tools::md5sum(part)),finished_utc=format(Sys.time(),tz="UTC",usetz=TRUE))
  saveRDS(old,rpart);if(!file.rename(part,data)||!file.rename(rpart,receipt))stop("Could not finalize output.",call.=FALSE)
  invisible(old)
}

gdelt_search <- function(from,to,table=c("gkg","events","mentions"),terms=character(),fields=NULL,mode=c("any","all"),regex=FALSE,filters=list(),columns=NULL,streams=c("eng","translation"),output_dir,cache_dir=file.path(output_dir,"catalog"),refresh=FALSE,chunk_rows=2000L,strict=TRUE,retries=3L,timeout=300,delay=0.15,continue_on_error=FALSE,verify_existing=FALSE,catalog=NULL,workers=2L) {
  if(!is.numeric(workers)||length(workers)!=1L||is.na(workers)||!is.finite(workers)||workers!=as.integer(workers)||workers<1||workers>8) stop("workers must be an integer from 1 to 8.",call.=FALSE)
  workers<-as.integer(workers)
  .download_limits(retries,timeout)
  table<-match.arg(table);mode<-match.arg(mode);streams<-sort(unique(match.arg(streams,names(.index),several.ok=TRUE)))
  b<-.bounds(from,to);q<-.query(table,terms,fields,mode,regex,filters,columns)
  if(length(chunk_rows)!=1L||is.na(chunk_rows)||chunk_rows<1||length(retries)!=1L||is.na(retries)||retries<1||length(delay)!=1L||is.na(delay)||delay<0)stop("Invalid processing limits.",call.=FALSE)
  if(!is.null(catalog)) catalog<-.check_catalog(catalog)
  out<-.dir(output_dir);config<-list(version="0.1.0",from=as.character(.date(from)),to=as.character(.date(to)),streams=streams,query=q,strict=strict,custom_catalog=catalog)
  cfg<-file.path(out,"query.rds")
  if(file.exists(cfg)) { if(!identical(readRDS(cfg),config)) stop("Use a separate output_dir for a different query or date range.",call.=FALSE) } else .atomic_rds(config,cfg)
  ranges<-.year_ranges(from,to);errors<-0L
  for(i in seq_along(ranges)) {
    rr<-ranges[[i]]; a<-.bounds(rr[1],rr[2]);
    x<-if(is.null(catalog)) gdelt_catalog(rr[1],rr[2],table,streams,cache_dir,refresh=refresh&&i==1L,retries=retries,timeout=timeout) else catalog[catalog$day>=a[1]&catalog$day<=a[2]&catalog$table==table&catalog$stream%in%streams,,drop=FALSE]
    if(!nrow(x)) next
    for(g in split(x,paste(x$day,x$stream,sep="_"))) {
      row.names(g)<-NULL
      tryCatch({r<-.run_group(g,q,out,as.integer(chunk_rows),strict,as.integer(retries),timeout,delay,verify_existing,workers);message(g$day[1]," ",g$stream[1],": ",sum(r$ledger$matches)," / ",sum(r$ledger$rows)," rows.");if("invalid_utf8"%in%names(r$ledger) && sum(r$ledger$invalid_utf8)>0) message("  ",sum(r$ledger$invalid_utf8)," row(s) contained invalid UTF-8 bytes, escaped as <xx>.")},error=function(e){
        log<-file.path(out,"errors.csv"); rec<-data.frame(day=g$day[1],stream=g$stream[1],error=conditionMessage(e),stringsAsFactors=FALSE)
        utils::write.table(rec,log,sep=",",row.names=FALSE,col.names=!file.exists(log),append=file.exists(log),qmethod="double")
        errors<<-errors+1L;if(!continue_on_error||inherits(e,"gdelt_network_stop"))stop(e)
      })
    }
  }
  if(errors) warning(errors," groups failed; see errors.csv and rerun same query.",call.=FALSE)
  invisible(list(output_dir=out,files=gdelt_files(out),coverage=gdelt_coverage(out),failed_groups=errors))
}
.receipts <- function(output_dir) list.files(file.path(output_dir,"coverage"),pattern="\\.rds$",full.names=TRUE,recursive=TRUE)
gdelt_files <- function(output_dir) {
  r<-.receipts(output_dir);if(!length(r))return(character())
  p<-vapply(r,function(y){o<-readRDS(y); file.path(output_dir,"data",o$catalog$stream[1],substr(o$catalog$day[1],1,4),paste0(o$catalog$day[1],".csv.gz"))},character(1))
  if(any(!file.exists(p)))stop("A completed receipt has no corresponding data file.",call.=FALSE);unname(p)
}
gdelt_coverage <- function(output_dir,detail=FALSE) {
  if(.is_multi(output_dir)) return(gdelt_multi_coverage(output_dir,detail))
  r<-.receipts(output_dir);if(!length(r))return(data.frame())
  o<-lapply(r,function(y){z<-readRDS(y);l<-z$ledger; p<-file.path(output_dir,"data",l$stream[1],substr(l$day[1],1,4),paste0(l$day[1],".csv.gz")); if(!file.exists(p)||file.info(p)$size!=z$output_bytes)stop("Completed extract is missing or changed: ",p,call.=FALSE);if(!"invalid_utf8"%in%names(l)) l$invalid_utf8<-NA_real_;l<-.multiline_ledger(l);if(detail)return(l);data.frame(day=l$day[1],stream=l$stream[1],files=nrow(l),bytes=sum(l$bytes),rows=sum(l$rows),matches=sum(l$matches),malformed=sum(l$malformed),invalid_utf8=sum(l$invalid_utf8),multiline_records=.known_sum(l$multiline_records),multiline_extra_lines=.known_sum(l$multiline_extra_lines),multiline_audited_files=sum(!is.na(l$multiline_records)),raw_audited_files=sum(l$raw_stream_audited%in%TRUE),slot_complete=identical(sort(substr(l$name,1,14)),paste0(l$day[1],sprintf("%02d%02d00",rep(0:23,each=4),rep(c(0,15,30,45),24)))),stringsAsFactors=FALSE)})
  d<-do.call(rbind,o);row.names(d)<-NULL;d
}
# Completeness describes 96 acquisition slots per stream, not unique articles or all news on Earth.
gdelt_daily <- function(output_dir) {
  cfg<-readRDS(file.path(output_dir,"query.rds"));if(identical(cfg$kind,"multi")) return(gdelt_multi_daily(output_dir));c<-gdelt_coverage(output_dir)
  days<-format(seq(as.Date(cfg$from),as.Date(cfg$to),by="day"),"%Y%m%d")
  grid<-expand.grid(day=days,stream=cfg$streams,stringsAsFactors=FALSE)
  if(nrow(c)) grid<-merge(grid,c,by=c("day","stream"),all.x=TRUE) else {for(n in c("files","bytes","rows","matches","malformed","invalid_utf8","multiline_records","multiline_extra_lines","multiline_audited_files","raw_audited_files")) grid[[n]]<-NA_real_;grid$slot_complete<-NA}
  grid$observed_files<-ifelse(is.na(grid$files),0,grid$files)
  grid$complete<-!is.na(grid$slot_complete)&grid$slot_complete&!is.na(grid$malformed)&grid$malformed==0
  grid$observed_share<-ifelse(!is.na(grid$rows)&grid$rows>0,grid$matches/grid$rows,NA_real_)
  grid$full_day_matches<-ifelse(grid$complete,grid$matches,NA_real_)
  grid$full_day_share<-ifelse(grid$complete,grid$observed_share,NA_real_)
  grid[order(grid$day,grid$stream),,drop=FALSE]
}
gdelt_parquet <- function(output_dir,parquet_dir,compression_level=6L) {
  if(!requireNamespace("arrow",quietly=TRUE)||utils::packageVersion("arrow")<"7.0.0")
    stop("Install the optional arrow package (version 7.0.0 or later) first.",call.=FALSE)
  # Limit libarrow's worker pools during conversion; restore the caller's
  # settings even if an output validation or write fails.
  cpu<-arrow::cpu_count(); io<-arrow::io_thread_count()
  on.exit(arrow::set_cpu_count(cpu),add=TRUE)
  on.exit(arrow::set_io_thread_count(io),add=TRUE)
  arrow::set_cpu_count(min(2L,cpu))
  arrow::set_io_thread_count(min(2L,io))
  dest<-.dir(parquet_dir);cfg<-readRDS(file.path(output_dir,"query.rds")); files<-gdelt_files(output_dir)
  all_fields<-if(identical(cfg$kind,"multi")) c(cfg$columns,".query_id",".source_file",".source_stream") else c(cfg$query$columns,".source_file",".source_stream")
  for(f in files){
    stream<-basename(dirname(dirname(f))); d<-.dir(file.path(dest,stream,basename(dirname(f)))); name<-file.path(d,sub("\\.csv\\.gz$",".parquet",basename(f)))
    if(file.exists(name))stop("Refusing to overwrite ",name,call.=FALSE)
    tmp<-paste0(name,".part");on.exit(unlink(tmp),add=TRUE)
    tbl<-utils::read.csv(f,colClasses="character",na.strings=NULL,check.names=FALSE,fileEncoding="UTF-8")
    if(!identical(names(tbl),all_fields))stop("Unexpected extract columns.",call.=FALSE)
    arrow::write_parquet(tbl,tmp,compression="zstd",compression_level=compression_level)
    if(!file.rename(tmp,name))stop("Cannot save Parquet.",call.=FALSE)
  };invisible(dest)
}
