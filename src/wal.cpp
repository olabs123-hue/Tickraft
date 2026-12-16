#include "tickraft/wal.hpp"
#include <cerrno>
#include <cstdint>
#include <stdexcept>
#include <system_error>
#include <vector>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
namespace tickraft {
namespace {
void syscheck(bool ok,const char* what){if(!ok)throw std::system_error(errno,std::generic_category(),what);}
void write_all(int fd,const std::uint8_t* b,std::size_t n){while(n){ssize_t k=::write(fd,b,n);if(k<0&&errno==EINTR)continue;syscheck(k>0,"wal write");n-=static_cast<std::size_t>(k);b+=k;}}
void read_exact(int fd,std::uint8_t* b,std::size_t n){while(n){ssize_t k=::read(fd,b,n);if(k<0&&errno==EINTR)continue;syscheck(k>0,"wal read");n-=static_cast<std::size_t>(k);b+=k;}}
std::uint32_t u32(const std::uint8_t* p){return (std::uint32_t(p[0])<<24)|(std::uint32_t(p[1])<<16)|(std::uint32_t(p[2])<<8)|p[3];}
}
WriteAheadLog::WriteAheadLog(const std::string& path){fd_=::open(path.c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0644);syscheck(fd_>=0,"open wal");}
WriteAheadLog::~WriteAheadLog(){if(fd_>=0)::close(fd_);}
void WriteAheadLog::append(const Message& m){auto b=encode(m);std::uint32_t n=static_cast<std::uint32_t>(b.size());std::uint8_t h[4]={static_cast<std::uint8_t>(n>>24),static_cast<std::uint8_t>(n>>16),static_cast<std::uint8_t>(n>>8),static_cast<std::uint8_t>(n)};
 syscheck(::lseek(fd_,0,SEEK_END)>=0,"seek wal end");write_all(fd_,h,4);write_all(fd_,b.data(),b.size());syscheck(::fsync(fd_)==0,"fsync wal");}
std::vector<Message> WriteAheadLog::recover(){syscheck(::lseek(fd_,0,SEEK_SET)>=0,"seek wal start");auto file_size=::lseek(fd_,0,SEEK_END);syscheck(file_size>=0,"size wal");syscheck(::lseek(fd_,0,SEEK_SET)>=0,"seek wal start");std::vector<Message> out;off_t pos=0;
 while(pos<file_size){const off_t record_start=pos;
 if(file_size-pos<4){syscheck(::ftruncate(fd_,record_start)==0,"truncate trailing header");break;}
 std::uint8_t h[4];read_exact(fd_,h,4);pos+=4;auto n=u32(h);
 if(n<kMinFrameSize || n>kMinFrameSize+kMaxPayload)throw std::runtime_error("invalid WAL record length");
 if(file_size-pos<n){syscheck(::ftruncate(fd_,record_start)==0,"truncate trailing frame");break;}
 std::vector<std::uint8_t> b(n);read_exact(fd_,b.data(),n);pos+=n;
 // A fully present corrupt record is an error, not a recoverable torn tail.
 out.push_back(decode(b));
 }
 syscheck(::lseek(fd_,0,SEEK_END)>=0,"seek WAL end");return out;
}
}
