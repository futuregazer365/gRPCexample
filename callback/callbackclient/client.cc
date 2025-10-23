#include <grpcpp/grpcpp.h>
#include <chrono>
#include <iostream>
#include <fstream>
#include <memory>
#include <string>
#include <future>  // 用于 std::promise 和 std::future
#include <functional>  // 用于 std::function
#include <mutex> // 用于 std::mutex
#include <thread> // 用于 std::thread
#include <filesystem> // 用于文件操作跨平台
#include "controller.grpc.pb.h"  // 同样引入
#include <grpcpp/alarm.h>// 异步定时器

const int CHUNK_SIZE = 1024 * 1024 * 3;    // 每个文件块的大小 3MB
const int TARGET_RATE = 1024 * 1024 * 100;  // 目标速度100MB/s

class Reader : public grpc::ClientReadReactor<controller::LogEntry> 
{
 public:
  Reader(controller::Controller::Stub* stub, controller::GetLogsRequest request)
      :request_(request) {
    stub->async()->GetRealtimeLogs(&context_, &request_, this);
    StartRead(&log_entry_);
    StartCall();
  }
  void OnReadDone(bool ok) override {
    if (ok) {
      // // 获取当前时间点
      auto now = std::chrono::system_clock::now();
      // 转换为毫秒时间戳
      auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                        now.time_since_epoch())
                        .count();
      auto s = millis - log_entry_.timestamp();
      std::cout << "[ASYNC LOG RECEIVED] "
                << " Time : " << s << "millsecond"
                << ", Level : " << log_entry_.level()
                << ", Message : " << log_entry_.message() << std::endl;
      // 继续读取下一条日志
      StartRead(&log_entry_);
    }
  }
  void OnDone(const grpc::Status& status) override {
    std::unique_lock<std::mutex> l(mu_);
    status_ = status;
    done_ = true;
    cv_.notify_one();
  }
  grpc::Status Await() {
    std::unique_lock<std::mutex> l(mu_);
    cv_.wait(l, [this] { return done_; });
    return std::move(status_);
  }

  bool IsDone() {
    std::unique_lock<std::mutex> l(mu_);
    return done_;
  }

  void Cancel() {
    context_.TryCancel();
  }

 private:
  grpc::ClientContext context_;
  grpc::Status status_;
  controller::LogEntry log_entry_;
  controller::GetLogsRequest request_;
  bool done_ = false;
  std::mutex mu_;
  std::condition_variable cv_;
};

class Writer : public ::grpc::ClientWriteReactor<controller::FileChunk> 
{
 public:
  Writer(controller::Transfer::Stub* stub, std::string filename)
      : filename_(filename)
  {
    stub->async()->Upload(&context_, &response_, this);
    buffer = new char[CHUNK_SIZE];
    //打开文件
    infile.open(filename_, std::ios::binary | std::ios::in);
    if (!infile.is_open()) {
      std::cerr << "Error: File not found" << std::endl;
      return;
    }
    // 初始化发送时间
    last_send_time_ = std::chrono::steady_clock::now();
    ReadChunk();
    StartWrite(&chunk);
    StartCall();
  }
  void OnWriteDone(bool ok) override 
  {
    if (ok) {
      //ReadChunk();
      //StartWrite(&chunk);
      SendDataApplyRateLimit(CHUNK_SIZE);
    } else {
      std::cout << "Failed to send chunk." << std::endl;
    }
  }
  void OnDone(const grpc::Status& status) override
  {
    rate_limit_alarm_.Cancel();
    std::unique_lock<std::mutex> l(mu_);
    len = response_.write_pos();
    status_ = status;
    done_ = true;
    cv_.notify_one();
  }

  grpc::Status Await() 
  {
    std::unique_lock<std::mutex> l(mu_);
    cv_.wait(l, [this] { return done_; });
    return std::move(status_);
  }

  bool IsDone()
  {
    std::unique_lock<std::mutex> l(mu_);
    return done_;
  };

  void Cancel() 
  {
    rate_limit_alarm_.Cancel();
    context_.TryCancel(); 
  }

  unsigned long getLen() 
  {
    return len; 
  }
 private:
  void ReadChunk()
  {
    // 使用已打开的文件流读取数据
    if (!infile.is_open()) {
      std::cerr << "File not opened" << std::endl;
      StartWritesDone();
      return;
    }
    // 检查是否读取到文件末尾
    if (infile.eof()) {
      std::cout << "Reached end of file." << std::endl;
      infile.close();
      StartWritesDone();
      return;
    }
    //读取文件流
    infile.read(buffer, CHUNK_SIZE);
    chunk.set_content(buffer, infile.gcount());  // request 参数设置
    chunk.set_filename(filename_);
    len += infile.gcount();

  }

  void SendDataApplyRateLimit(size_t bytes_sent) {
    auto now = std::chrono::steady_clock::now();

    // 计算按目标速率发送 bytes_sent 字节所需的微秒数
    auto required_interval = std::chrono::microseconds(
        static_cast<int64_t>(bytes_sent * 1000000LL / TARGET_RATE));

    // 计算实际经过的时间
    auto elapsed = now - last_send_time_;

    // 如果实际时间间隔小于理论值，需要等待
    if (elapsed < required_interval) {
      auto wait_time = required_interval - elapsed;

      // 把 wait_time 转为 system_clock::duration，用于构造 Alarm 的 deadline
      auto wait_time_sys =
          std::chrono::duration_cast<std::chrono::system_clock::duration>(
              wait_time);
      auto deadline = std::chrono::system_clock::now() + wait_time_sys;
      // 使用Alarm实现非阻塞等待
      rate_limit_alarm_.Set(deadline,
                            [this,now](bool ok){
                              if (ok) {
                                this->last_send_time_ = now;
                                ReadChunk();
                                StartWrite(&chunk);
                              }});
    } else 
    {
      // 不需要等待，直接发送下一个块
      last_send_time_ = now;
      ReadChunk();
      StartWrite(&chunk);
    }
  }

  grpc::ClientContext context_;
  controller::UploadStatus response_;
  controller::FileChunk chunk;
  grpc::Status status_;
  std::ifstream infile;
  char* buffer;
  std::string filename_;
  bool done_ = false; 
  unsigned long len = 0;
  std::mutex mu_;
  std::condition_variable cv_;
  std::chrono::steady_clock::time_point last_send_time_;
  grpc::Alarm rate_limit_alarm_;
};

class Chatter: public grpc::ClientBidiReactor<controller::ClientMessage,
                                     controller::ServerMessage> 
{
 public:
  Chatter(controller::BidirectionalStreaming::Stub* stub) 
  {
    stub->async()->Chat(&context_, this);
    client_msg.set_message(std::to_string(_counter));
    StartWrite(&client_msg);
    StartCall();
  };
  
  void OnWriteDone(bool ok) override {
    if (ok) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      printChatContent(_counter);
      StartRead(&server_note);
    } 
    else {
    }
  }
  void OnReadDone(bool ok) override {
    if (ok) {
      _counter = std::stoi(server_note.message());
      std::cout << "Hello client , I cliped " << _counter << " you cliped "
                << _counter + 1 << std::endl;
      _counter += 1;
      client_msg.set_message(std::to_string(_counter));
      StartWrite(&client_msg);
    } else {
    }
  }
  void OnDone(const grpc::Status& s) override {
    std::unique_lock<std::mutex> lock(mu_);
    status_ = s;
    done_ = true;
    cv_.notify_one();
  }
  grpc::Status Await() {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock,
             [this] { return done_; });  // 外部线程在此处等待，直到done_为true
    return std::move(status_);
  }
  bool IsDone() {
    std::unique_lock<std::mutex> l(mu_);
    return done_;
  };
  void Cancel() 
  {
    context_.TryCancel(); 
  }
 private:
  void printChatContent(int counter) {
    _counter = counter;
    std::cout << "Hello Server , I cliped " << counter << " you cliped "
              << counter + 1 << std::endl;
    if (counter>=20)
    {
      StartWritesDone();
    }
  };
  grpc::ClientContext context_;
  controller::ClientMessage client_msg;
  controller::ServerMessage server_note;
  std::mutex mu_;
  std::condition_variable cv_;
  grpc::Status status_;
  bool done_ = false;
  int _counter = 10;
};

class ControllerClient 
{
 public:
  ControllerClient(std::shared_ptr<grpc::Channel> channel)
      : stub_(controller::Controller::NewStub(channel)) {
  }  // 通过 Channel 创建 Stub


  // 客户端同步调用：发起 RPC 调用，就像调用一个本地方法
  std::string GetVersion() {
    controller::GetVersionRequest request;
    controller::GetVersionResponse response;
    grpc::ClientContext context;
    grpc::Status status = stub_->GetVersion(&context, request, &response);

    if (status.ok()) {
      return response.version();
    } else {
      std::cout << status.error_code() << ": " << status.error_message()
                << std::endl;
      return "RPC failed";
    }
  }

  // 客户端异步future/promise调用：发起 RPC 调用，就像调用一个本地方法
  std::future<std::string> GetVersionAsync() 
  {
    auto promise = std::make_shared<std::promise<std::string>>();
    // 创建请求和响应对象
    auto* context = new grpc::ClientContext();
    auto* request = new controller::GetVersionRequest();
    auto* response = new controller::GetVersionResponse();
    auto* status = new grpc::Status();

    // 发起异步 RPC 调用
    stub_->async()->GetVersion(
        context, request, response,
        [context, request, response, status, promise](grpc::Status s) {
          *status = std::move(s);
          std::string version;
          if (status->ok()) {
            version = response->version();
          } else {
            version = "RPC failed: " + status->error_message();
          }
          // 设置 promise 的值
          promise->set_value(version);

          // 清理资源
          delete context;
          delete request;
          delete response;
          delete status;
        });
    return promise->get_future();
  }

  // 客户端异步回调函数调用：发起 RPC 调用，就像调用一个本地方法
  void GetVersionAsyncbyCallback(
      std::function<void(const std::string&, const grpc::Status&)> callback) {
    auto* context = new grpc::ClientContext();
    auto* request = new controller::GetVersionRequest();
    auto* response = new controller::GetVersionResponse();
    auto* status = new grpc::Status();
    // 发起异步调用
    stub_->async()->GetVersion(
        context, request, response,
        [context, request, response, status, callback](grpc::Status s) {
          *status = std::move(s);

          // 处理结果
          std::string version;
          if (status->ok()) {
            version = response->version();
          } else {
            version = "RPC failed: " + status->error_message();
          }

          // 调用回调函数
          callback(version, *status);

          // 清理资源
          delete context;
          delete request;
          delete response;
          delete status;
        });

  }

  void GetRealtimeLogs() {
    controller::GetLogsRequest request;

    controller::LogEntry log_entry;
    grpc::ClientContext context;

    // 调用流式 RPC，获取一个 reader
    std::unique_ptr<grpc::ClientReader<controller::LogEntry>> reader(
        stub_->GetRealtimeLogs(&context, request));

    std::cout << "Subscribed to log stream. Waiting for logs..." << std::endl;
    
    // 在循环中不断读取从服务端推送来的日志
    while (reader->Read(&log_entry)) {
      std::cout << "[LOG RECEIVED] " << " Time : " << log_entry.timestamp()
                << ", Level : " << log_entry.level() << ", Message : "
                << log_entry.message()
                << std::endl;
    }

    // 当 Read() 返回 false 后，通过 Finish() 获取最终的状态
    grpc::Status status = reader->Finish();
    // 错误处理：检查最终状态
    if (status.ok()) {
      std::cout << " Log stream finished cleanly." << std::endl;
    } else {
      std::cout << " RPC failed with error : " << status.error_code() << ": " << status.error_message()
                << std::endl;
    }
  }

  void GetRealtimeLogsAsync() 
  {
    controller::GetLogsRequest request;
    Reader reader(stub_.get(), request);
    if (1)
    {//Await函数不是ClientReadReactor 的方法。这只是为了简化而添加的，以便示例知道 RPC 已完成
      grpc::Status status = reader.Await();
      if (status.ok()) {
        std::cout << "RealtineLogs rpc succeeded." << std::endl;
      } else {
        std::cout << "RealtineLogs rpc failed." << std::endl;
      }
    }
    if(0) {  // 另一种等待方式
      while (!reader.IsDone()) 
      {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
  }

  // 修改后的异步流式调用 - 返回共享指针以便外部管理生命周期
  std::shared_ptr<Reader> GetRealtimeLogsAsync1() {
    controller::GetLogsRequest request;

    // 使用共享指针创建Reader，确保生命周期延长
    auto reader = std::make_shared<Reader>(stub_.get(), request);

    // 将reader添加到活动列表中，确保它不会被提前销毁
    {
      std::lock_guard<std::mutex> lock(readers_mutex_);
      active_readers_.push_back(reader);
    }

    return reader;
  }

  // 清理已完成的读取器
  void CleanupCompletedReaders() {
    std::lock_guard<std::mutex> lock(readers_mutex_);
    auto it = active_readers_.begin();
    while (it != active_readers_.end()) {
      if ((*it)->IsDone()) {
        it = active_readers_.erase(it);
        std::cout << "RealtineLogs rpc succeeded." << std::endl;
      } else {
        ++it;
      }
    }
  }

 private:
  std::unique_ptr<controller::Controller::Stub> stub_;
  std::vector<std::shared_ptr<Reader>> active_readers_;
  std::mutex readers_mutex_;
};

class TransferClient 
{
 public:
  TransferClient(std::shared_ptr<grpc::Channel> channel)
      : stub_(controller::Transfer::NewStub(channel)) {
  }  // 通过 Channel 创建 Stub

  void uploadFile(const std::string& filename) {
    controller::FileChunk chunk;      // 发送的文件块 request
    controller::UploadStatus status;  // 最终的上传状态 response
    char* buffer = new char[CHUNK_SIZE];
    grpc::ClientContext context;
    std::ifstream infile;
    unsigned long len = 0;

    auto start = std::chrono::steady_clock::now();
    infile.open(filename, std::ios::binary | std::ios::in);
    if (!infile.is_open()) {
      std::cerr << "Error: File not found" << std::endl;
      return;
    }

    // 调用流式 RPC，获取一个 writer
    std::unique_ptr<grpc::ClientWriter<controller::FileChunk>> writer(
        stub_->Upload(&context, &status));

    while (!infile.eof()) {
      infile.read(buffer, CHUNK_SIZE);
      chunk.set_content(buffer, infile.gcount());  // request 参数设置
      chunk.set_filename(filename);
      if (!writer->Write(chunk)) {
        std::cerr << "Error: Failed to write chunk" << std::endl;
        break;
      }
      len += infile.gcount();
    }
    infile.close();
    delete[] buffer;
    writer->WritesDone();
    grpc::Status grpc_status = writer->Finish();
    if (grpc_status.ok() && len == status.write_pos()) {
      auto end = std::chrono::steady_clock::now();
      std::cout << "File uploaded successfully" << std::endl;
      std::cout << "Time taken: "
                << std::chrono::duration_cast<std::chrono::milliseconds>(end -
                                                                         start)
                       .count()
                << "ms" << std::endl;
      std::cout << "File size: " << len << " bytes" << std::endl;
      auto speed = (len / std::chrono::duration_cast<std::chrono::milliseconds>(
                              end - start)
                              .count()) *
                   1000 / 1024 / 1024;
      std::cout << "Speed: " << speed << " MB/s" << std::endl;
    } else {
      std::cerr << "Error: " << grpc_status.error_message() << "len: " << len
                << " status.length(): " << status.write_pos() << std::endl;
    }

  };

  std::shared_ptr<Writer> uploadFileAsync(const std::string& filename) {
    // 使用共享指针创建Writer，确保生命周期延长
    auto writer = std::make_shared<Writer>(stub_.get(), filename);
    return writer;
  }
 private:
  std::unique_ptr<controller::Transfer::Stub> stub_;
};

class ChatClient {
 public:
  ChatClient(std::shared_ptr<grpc::Channel> channel)
      : stub_(controller::BidirectionalStreaming::NewStub(channel)) {}
  std::shared_ptr<Chatter> chatAsync(int counter_ini) {
    auto chatter = std::make_shared<Chatter>(stub_.get());
    return chatter;
  }
 private:
  std::unique_ptr<controller::BidirectionalStreaming::Stub> stub_;
};


int main(int argc, char** argv) {
  //std::string target_str = "192.168.68.200:50051";  // linux服务端地址
  //std::string target_str = "172.28.2.214:50051";  // 东楼linux服务端地址
  std::string target_str = "localhost:50051";
  auto channel =
      grpc::CreateChannel(target_str, grpc::InsecureChannelCredentials());
  // 创建一个到服务端的 Channel
  ControllerClient client(channel);
  if (0) 
  {
    // 1 使用异步一元调用
    auto future = client.GetVersionAsync();
    // 可以做其他工作...
    std::cout << "Doing other work while waiting for response..." << std::endl;
    // 等待结果（这会阻塞直到结果可用）
    std::string version = future.get();
    std::cout << "1 GetVersionAsync respose." << version << std::endl;
    // 2 使用同步一元调用
    std::string version2 = client.GetVersion();
    std::cout << "2 GetVersion respose." << version2 << std::endl;
    // 3 使用异步一元调用
    std::string version3;
    bool done = false;
    client.GetVersionAsyncbyCallback(
        [&](const std::string& version, const grpc::Status& status) {
          version3 = version;
          done = true;
        });
    while (!done) {
    }
    std::cout << "3 GetVersionAsyncbyCallback respose." << version3
              << std::endl;
    // 4 使用流式调用（阻塞）
    client.GetRealtimeLogs();
    std::cout << "4 GetRealtimeLogs completed." << std::endl;
    // 5 使用流式调用（异步）,但是主线程还是阻塞等待
    client.GetRealtimeLogsAsync();
    std::cout << "5 GetRealtimeLogsAsync completed." << std::endl;
  }
  if (0) 
  {
    // 6 使用流式调用（异步）,主线程不阻塞
    auto reader = client.GetRealtimeLogsAsync1();
    //  主线程可以继续做其他工作
    //for (int i = 0; i < 10; ++i) {
    //  std::cout << "Main thread working... " << i << std::endl;
    //  std::this_thread::sleep_for(std::chrono::seconds(1));

    //  // 示例：5秒后取消日志流
    //  //if (i == 5) {
    //  //  std::cout << "Cancelling log stream..." << std::endl;
    //  //  reader->Cancel();
    //  //}
    //  
    //  // 定期清理已完成的读取器
    //  if (i % 3 == 0) {
    //    client.CleanupCompletedReaders();
    //  }
    //}
    reader->Await();
    std::cout << "6 GetRealtimeLogsAsync1 completed." << std::endl;
  }

  
  
  if (1) {
    // 创建一个到服务端的 Channel
    TransferClient transfer_client(channel);
    std::filesystem::path exe_path =
        std::filesystem::canonical(argv[0])
            .parent_path();  // 获取可执行文件所在目录
    std::filesystem::path filename = exe_path / "3.0.1-test.331.zip";
    // 7 使用流式调用上传文件（客户端阻塞，服务端异步）
    //std::filesystem::path filename = "C:\\Users\\suzhexian\\repos\\grpc\\examples\\cpp\\callback\\callback\\x64\\Debug\\3.0.1-test.331.zip";
    //transfer_client.uploadFile(filename.string());
    //std::cout << "7 uploadFile completed." << std::endl;

    // 8 使用流式调用上传文件（客户端异步，服务端异步）
    auto writer = transfer_client.uploadFileAsync(filename.string());
    auto start = std::chrono::steady_clock::now();
    while (!writer->IsDone()) {
    }
    long long len = writer->getLen();
    auto end = std::chrono::steady_clock::now();
    auto duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - start)
            .count();
    auto speed = (len * 1000.0) / duration / (1024 * 1024);
    std::cout << "Actual Speed: " << speed
              << " MB/s (Target: " << (TARGET_RATE / (1024.0 * 1024.0))
              << " MB/s)" << std::endl;
    std::cout << "8 uploadFile completed." << std::endl;
  }
  if (0)
  {
    // 9 使用双向流式调用（客户端异步，服务端异步）
    ChatClient chat_client(channel);
    auto chatter = chat_client.chatAsync(0);
    while (!chatter->IsDone()) {
    }   
    std::cout << "9 chatAsync completed." << std::endl;
  }

  return 0;
}
