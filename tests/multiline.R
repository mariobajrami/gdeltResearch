library(gdeltResearch)
scan<-getFromNamespace(".scan_blocks","gdeltResearch")
fixture<-file.path("fixtures","multiline.zip")
row<-data.frame(name="20180613161500.gkg.csv.zip",stream="eng")
for(k in c(1L,2L,3L,4L,2000L)){
  records<-list();z<-scan(fixture,row,"gkg",function(m)records[[length(records)+1L]]<<-m,k,TRUE)
  d<-do.call(rbind,records)
  stopifnot(z$rows==4L,z$malformed==0L,z$invalid_utf8==1L,z$multiline_records==1L,z$multiline_extra_lines==2L,
            identical(unname(d[,"GKGRECORDID"]),paste0("20180613161500-",c(0,1,1,3))),
            identical(unname(d[,"Extras"][2]),"<PAGE_AUTHORS>first\n\n second<ff></PAGE_AUTHORS>"))
}
bad<-file.path("fixtures","unrepairable.zip")
stopifnot(inherits(try(scan(bad,row,"gkg",function(m){},2L,TRUE),silent=TRUE),"try-error"))
z<-scan(bad,row,"gkg",function(m){},2L,FALSE)
stopifnot(z$rows==3,z$malformed==1,z$multiline_records==0)
cat("PASS: verified multiline logical records across chunk boundaries, invalid bytes, duplicate source IDs and strict anomaly rejection.\n")

# Closing the split author element can be followed by complete timestamp/URL tags.
for(k in c(1L,2L,2000L)){
  records<-list();z<-scan(file.path("fixtures","multiline_suffix.zip"),row,"gkg",function(m)records[[length(records)+1L]]<<-m,k,TRUE)
  d<-do.call(rbind,records)
  stopifnot(z$rows==2L,z$malformed==0L,z$multiline_records==1L,z$multiline_extra_lines==1L,
            grepl("</PAGE_AUTHORS><PAGE_PRECISEPUBTIMESTAMP>20180613134700</PAGE_PRECISEPUBTIMESTAMP><PAGE_ALTURL_AMP>https://example.invalid/amp</PAGE_ALTURL_AMP>",d[1,"Extras"],fixed=TRUE))
}
stopifnot(inherits(try(scan(file.path("fixtures","unrepairable_suffix.zip"),row,"gkg",function(m){},2L,TRUE),silent=TRUE),"try-error"))
