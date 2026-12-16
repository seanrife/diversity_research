# Descriptive summaries of already frozen results. No new fitting or selection.
args <- commandArgs(trailingOnly=TRUE)
root <- args[1]
out <- args[2]
dir.create(out, showWarnings=FALSE, recursive=TRUE)
read_table <- function(path) read.csv(file.path(root,path),check.names=FALSE, fileEncoding="UTF-8")
save_table <- function(t, file) write.csv(t, file.path(out,file), row.names=FALSE,na="")
screen <- read_table("round3/screen.csv")
pilot <- read_table("round3/papers.csv")
all_papers <- subset(pilot,dimension=="all")
dev <- read_table("round3/decisions.csv")
test <- read_table("external/decisions.csv")
choice <- readLines(file.path(root,"round3/choice.txt"))
stopifnot(choice==screen$method[1],!anyDuplicated(screen$method),
          nrow(screen)==160, length(unique(all_papers$papers))==1)
combined <- rbind(dev,test)
d <- all_papers[match(screen$method,all_papers$method),]
stopifnot(all(d$complete==screen$complete),all(d$assigned==screen$assigned))
summary <- data.frame(method=screen$method,dev_pass=screen$passes,
                      pilot_coverage=d$assigned/d$positions,complete=d$complete,
                      complete_rate=d$complete/d$papers)
cohorts <- c("academic","trialists","physicians","paris","paris/novel","nobel","nobel/novel","lexicon")
for (p in cohorts) {
    t <- subset(combined,panel==p)
    stopifnot(!anyDuplicated(t$method), all(screen$method %in% t$method))
    t <- t[match(screen$method,t$method),c("known","assigned","mismatches","coverage","risk","upper95","failure")]
    names(t) <- paste(p,names(t),sep="_")
    summary <- cbind(summary,t)
}
save_table(summary,"methods.csv")
delegations <- subset(test,startsWith(panel,"paris/group/") & method==choice)
stopifnot(nrow(delegations)==32,all(delegations$known>=100))
delegations$passed <- with(delegations,coverage>=.5 & !is.na(risk) & risk<=.05)
delegations <- delegations[order(delegations$coverage),]
save_table(delegations,"delegations.csv")
save_table(subset(combined,method==choice),"selected.csv")
save_table(subset(pilot,method==choice),"pilot.csv")
# Plot the geographic screen and paper retention. Names are delegations, never author origins.
png(file.path(out,"selection.png"),width=2050,height=970,res=170,type="cairo",bg="white")
layout(matrix(1:2,nrow=1))
par(family="sans",mar=c(4.1,4.2,3.8,1.4),mgp=c(2.5,.66,0),las=1,
    fg="#384859",col.axis="#384859",col.main="#132B41",tck=-.013,bty="n")
plot(NA,xlim=c(0,100),ylim=c(0,13.5),xaxs="i",yaxs="i",xlab="",ylab="",axes=FALSE)
rect(50,0,100,5,col="#E4F3ED",border=NA)
abline(h=c(0,3,6,9,12),col="#D9E1E6")
abline(h=5,v=50,col="#58717E",lty=2)
axis(1,at=seq(0,100,25))
axis(2,at=c(0,3,6,9,12))
mtext("Coverage (%)",1,line=2.4,cex=.88)
mtext("Mismatch among assignments (%)",2,line=2.45,las=0,cex=.88)
title("Paris 2024 delegations",adj=0,line=2,cex.main=1.12)
mtext("32 delegations with at least 100 records",3,line=.65,adj=0,cex=.82)
with(delegations,points(coverage*100,risk*100,pch=21,bg=ifelse(passed,"#187664","#BD4630"),
                        col="white",cex=1.32,xpd=NA))
ix <- which(!delegations$passed)
stopifnot(identical(delegations$panel[ix],paste0("paris/group/",c("République populaire de Chine","République de Corée","Inde"))))
text(100*delegations$coverage[ix],100*delegations$risk[ix],
     c("China","South Korea","India"),pos=c(4,3,4),offset=.65,col="#852E1E",cex=.84)
text(75,4.35,"Meets both criteria",col="#175D52",cex=.76)
par(mar=c(4.1,4.7,3.8,1.3))
s <- subset(pilot,method==choice & dimension=="size")
s <- s[match(c("11+","6-10","3-5","2","1"),s$level),]
plot(NA,xlim=c(0,100),ylim=c(.45,5.55),xaxs="i",yaxs="i",axes=FALSE,xlab="",ylab="")
axis(1,at=seq(0,100,25))
axis(2,at=1:5,labels=s$level,tick=FALSE)
mtext("Papers with every position classified (%)",1,line=2.4,cex=.87)
mtext("Team size",2,line=2.9,las=0,cex=.88)
title("Enriched bylines",adj=0,line=2,cex.main=1.12)
mtext("2,035 nonempty papers in the pilot",3,line=.65,adj=0,cex=.82)
value <- s$complete/s$papers*100
rect(0,1:5-.24,100,1:5+.24,col="#EFF3F5",border=NA)
rect(0,1:5-.24,value,1:5+.24,col="#245773",border=NA)
text(value+1.8,1:5,sprintf("%.1f%%",value),adj=0,cex=.9,col="#143D54")
invisible(dev.off())
passed <- function(tag) {
    t <- subset(combined, panel==tag & method %in% screen$method)
    ok <- with(t, coverage>=.5 & !is.na(upper95) & upper95<=.02)
    data.frame(cohort=tag, eligible=nrow(t), passed=sum(ok,na.rm=TRUE),
               maximum_effective_n=max(t$effective_n))
}
save_table(do.call(rbind,lapply(cohorts,passed)),"screens.csv")
