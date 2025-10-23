// server.cc (新的单次 RPC 服务实现)
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <fstream>
#include "controller.grpc.pb.h"
#include <grpcpp/alarm.h>
const int CHUNK_SIZE = 1024 * 1024 * 3;  // 每个文件块的大小 3MB


// 1. 我们需要为每个 RPC 方法创建一个 Reactor 类
//    这个类继承自 gRPC 提供的 ServerUnaryReactor
class GreeterReactor : public grpc::ServerUnaryReactor {
 public:
  // 构造函数接收请求和响应对象
  GreeterReactor(const controller::GetVersionRequest* request,
                 controller::GetVersionResponse* response)
      : request_(request), response_(response) {
    // 在这里可以开始处理业务逻辑
    std::cout << "Reactor created. Processing GetVersion request..."
              << std::endl;
    std::string version_str = "Async Core Service v2.0.0";
    response_->set_version(version_str);
    // 延时2000ms，模拟耗时操作
    // Sleep(2000);
    // 当业务逻辑处理完毕，调用 Finish() 告诉 gRPC 框架可以发送响应了
    Finish(grpc::Status::OK);
  }

  // 2. 当整个 RPC 调用（包括响应发送）彻底完成时，gRPC 会调用这个方法
  void OnDone() override {
    std::cout << "Reactor is done. Deleting self." << std::endl;
    // 在这里，我们可以安全地释放资源，比如删除自身
    delete this;
  }

  // 你也可以实现其他回调，如 OnCancel 或 OnSendInitialMetadataDone
  void OnCancel() override {
    std::cout << "GreeterReactor::OnCancel" << std::endl;
  }

  void OnSendInitialMetadataDone(bool ok) override {
    std::cout << "GreeterReactor::OnSendInitialMetadataDone: "
              << (ok ? "Success" : "Failed") << std::endl;
  }

 private:
  const controller::GetVersionRequest* request_;
  controller::GetVersionResponse* response_;
};

class LogStreamReactor : public grpc::ServerWriteReactor<controller::LogEntry> {
 public:
  // 构造函数接收请求，并立即开始发送第一条日志
  LogStreamReactor(const controller::GetLogsRequest* request)
      : request_(*request)  // 保存请求的副本（如果需要的话）
  {
    std::cout << "Client subscribed for logs (Async Reactor)." << std::endl;
    // 初始化时设置第一个定时器
    SetNextLogTimer();
  }

  // 当流完成时（无论成功、失败或取消），此方法被调用
  void OnDone() override {
    std::cout << "LogStreamReactor: OnDone called. Cleaning up." << std::endl;
    // 取消定时器，防止在对象销毁后触发回调
    alarm_.Cancel();
    // 在这里释放所有与此 Reactor 相关的资源
    delete this;
  }

  // 当客户端取消流时，此方法被调用
  void OnCancel() override {
    std::cout << "LogStreamReactor: Client cancelled the request." << std::endl;
    // OnCancel 之后通常会调用 OnDone，所以主要清理逻辑放在 OnDone
  }

  // 当上一次的 StartWrite() 操作完成时，此方法被调用
  void OnWriteDone(bool ok) override {
    // 'ok' 为 false 表示写入失败（例如，连接断开）
    if (!ok) {
      std::cout << "LogStreamReactor: Failed to write to stream. Connection "
                   "might be broken."
                << std::endl;
      // 不需要手动调用 Finish，当 OnWriteDone 返回后，gRPC 会自动处理清理
      // 最终会调用 OnDone
      return;
    }

    // 检查是否还有更多日志要发送
    if (log_counter_ <= 20) {
      // 如果上一次写入成功，就继续发送下一条
      SetNextLogTimer();
    } else {
      // 所有日志都已发送完毕
      std::cout << "LogStreamReactor: Finished sending all logs." << std::endl;
      // 发送一个 OK 状态来正常关闭流
      Finish(grpc::Status::OK);
    }
  }

 private:

  void SetNextLogTimer() {
    // 计算绝对时间点
    auto when = std::chrono::system_clock::now() + std::chrono::milliseconds(2000);
    // 设置定时器，触发时调用SendLog
    alarm_.Set(when, [this](bool ok) {
      if (ok) {
        SendLog();
      }
    });
  }

  void SendLog() {
    // 准备下一条日志
    // // 获取当前时间点
    auto now = std::chrono::system_clock::now();
    // 转换为毫秒时间戳
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                      now.time_since_epoch())
                      .count();
    log_entry_.set_timestamp(millis);
    log_entry_.set_level("INFO");
    log_entry_.set_message("This is async log message number " +
                           std::to_string(log_counter_));

    log_counter_++;

    // 模拟日志生成的延迟
    // 重要提示：在异步模型中，长时间的 sleep 会阻塞处理其他事件的线程！
    // 在真实应用中，这里应该是快速的非阻塞操作。
    // 为了演示，我们仍然使用 sleep，但要意识到它的影响。
    //std::this_thread::sleep_for(std::chrono::seconds(1));

    // 发起异步写入操作。我们传递 log_entry_ 的地址。
    // gRPC 会在 OnWriteDone 被调用之前保证这个地址是有效的。
    StartWrite(&log_entry_);
  }

  const controller::GetLogsRequest request_;
  controller::LogEntry log_entry_;  // 重用 LogEntry 对象以避免重复分配内存
  int log_counter_ = 10;
  grpc::Alarm alarm_;  // gRPC定时器对象
};

class ControllerServiceImpl final
    : public controller::Controller::CallbackService {
 public:
  // 3. 注意！我们不再重写 GetVersion，而是重写返回 ServerUnaryReactor* 的
  // GetVersion 方法
  //    （对于 CallbackService，它直接对应 RPC 方法名）。
  grpc::ServerUnaryReactor* GetVersion(
      grpc::CallbackServerContext* context,
      const controller::GetVersionRequest* request,
      controller::GetVersionResponse* response) override {
    // 这个方法的核心职责就是：创建一个新的 Reactor 实例，然后返回它
    // gRPC 框架会接管这个 Reactor 的生命周期
    return new GreeterReactor(request, response);
  }

  // 注意：服务类继承自 ...::CallbackService 而不是 ...::Service
  // 实现 GetRealtimeLogs 方法
  // 它不再返回 Status，而是返回一个 ServerWriteReactor*
  grpc::ServerWriteReactor<controller::LogEntry>* GetRealtimeLogs(grpc::CallbackServerContext* context,const controller::GetLogsRequest* request) 
    override 
  {
    // 创建一个新的 Reactor 来处理这个请求
    // gRPC 框架将拥有这个指针的所有权，并在 OnDone 中由我们自己 delete
    return new LogStreamReactor(request);
  }
};

class TransferServiceImpl final : public controller::Transfer::Service {
 public:
  grpc::Status Upload(grpc::ServerContext* context,
                      grpc::ServerReader<controller::FileChunk>* reader,
                      controller::UploadStatus* status) override 
  {
    controller::FileChunk chunk;
    std::ofstream outfile;
    const char* data;

    auto start = std::chrono::steady_clock::now();
    outfile.open("output.bin",
                 std::ios::binary | std::ios::out | std::ios::trunc);
    if (!outfile.is_open()) {
      std::cerr << "Error: Failed to open file" << std::endl;
      return grpc::Status::CANCELLED;
    }

    while (reader->Read(&chunk)) {
      data = chunk.content().c_str();
      outfile.write(data, chunk.content().length());
    }

    long pos = outfile.tellp();
    status->set_write_pos(pos);
    outfile.close();

    auto end = std::chrono::steady_clock::now();

    return grpc::Status::OK;
  };

};

class TransferReactor : public grpc::ServerReadReactor<controller::FileChunk> {
 public:
  TransferReactor(controller::UploadStatus* status) : status_(status)  
  {
    std::cout << "Server receive upload (Async Reactor)." << std::endl;
    outfile.open("outputservercallback.zip",
                 std::ios::binary | std::ios::out | std::ios::trunc);
    StartRead(&request_);
  };

  void OnDone() override {
    std::cout << "TransferReactor: OnDone called. Cleaning up." << std::endl;
    // 在这里释放所有与此 Reactor 相关的资源
    if (outfile.is_open()) {
      outfile.close();
    }
    delete this;
  }

  void OnCancel() override {
    std::cout << "TransferReactor: Client cancelled the request." << std::endl;
    // OnCancel 之后通常会调用 OnDone，所以主要清理逻辑放在 OnDone
  }

  void OnReadDone(bool ok) override 
  {
    // 'ok' 为 false 表示读取失败（例如，连接断开）
    if (!ok) {
      std::cout << "TransferReactor: Failed to Read from stream. Connection "
                   "might be broken."
                << std::endl;
      status_->set_success(false);
      Finish(grpc::Status::OK);
      return;
    } else {
        WriteChunk(request_);
        StartRead(&request_);
    }
  }
 private:
   void WriteChunk(const controller::FileChunk& chunk) 
   {
     // 这里实现将 chunk 写入文件的逻辑
     const char* buffer = nullptr;
     if (!outfile.is_open()) {
       std::cerr << "Error: Failed to open file" << std::endl;
       OnCancel();
     }
     buffer = chunk.content().c_str();
     outfile.write(buffer, chunk.content().length());
     long pos = outfile.tellp();
     status_->set_write_pos(pos);
     // 处理接收到的文件块
     // std::cout << "Received chunk of size: " << request_.content().size()<< std::endl;
   }
  controller::FileChunk request_;
  controller::UploadStatus *status_;
  std::ofstream outfile;
};

class TransferCallbackServiceImpl final:public controller::Transfer::CallbackService {
 public:
  grpc::ServerReadReactor<controller::FileChunk>* Upload(
  grpc::CallbackServerContext* context,
  controller::UploadStatus* response) override 
  {
    return new TransferReactor(response);
  }
}; 

class ChatReactor final
    : public grpc::ServerBidiReactor<controller::ClientMessage, controller::ServerMessage> {
 public:
  ChatReactor() {
    std::cout << "Server receive ClientMessage (Async Reactor)." << std::endl;
    StartRead(&_clientMessage);
  };
  void OnDone() override {
    std::cout << "ChatReactor: OnDone called. Cleaning up." << std::endl;
    delete this;
  };
  void OnCancel() override {
    std::cout << "ChatReactor: Client cancelled the request." << std::endl;
  };
  void OnReadDone(bool ok) override {
    // 'ok' 为 false 表示读取失败（例如，连接断开）
    if (!ok) {
      std::cout << "ChatReactor: Failed to Read from stream. Connection "
                   "might be broken."
                << std::endl;
      Finish(grpc::Status::OK);
      return;
    } else {
      int counter = std::stoi(_clientMessage.message());
      _serverMessage.set_message(std::to_string(counter + 1));  // 设置响应消息
      printChatContent(std::stoi(_clientMessage.message()));
      StartWrite(&_serverMessage);

    }
  };
  void OnWriteDone(bool ok) override 
  {
    if (!ok) {
      std::cout << "ChatReactor: Failed to Write from stream. Connection "
                   "might be broken."
                << std::endl;
      Finish(grpc::Status::OK);
      return;
    } else {
      StartRead(&_clientMessage);
    }
  }
 private:
  controller::ClientMessage _clientMessage;
  controller::ServerMessage _serverMessage;
  void printChatContent(int counter) 
  {
    _counter = counter; 
    std::cout << "Hello Client , you cliped " << counter << " I cliped "
              << counter + 1 << std::endl;

  };
  int _counter = 0;
};

class ChatCallbackServiceImpl final
    : public controller::BidirectionalStreaming::CallbackService 
{
  grpc::ServerBidiReactor<controller::ClientMessage,controller::ServerMessage>*
  Chat(grpc::CallbackServerContext* context) {
    return new ChatReactor();
  }
};

void RunServer() {
  std::string server_address("0.0.0.0:50051");
  // 这里根据你的服务类型选择正确的实现类，例如 ControllerServiceImpl 或
  ControllerServiceImpl service;
  TransferServiceImpl transfer_service;
  TransferCallbackServiceImpl transfer_callback_service;
  ChatCallbackServiceImpl chat_callback_service;

  grpc::ServerBuilder builder;
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());

  // 注册回调服务（异步模式）
  builder.RegisterService(&service);
  builder.RegisterService(&transfer_callback_service);
  builder.RegisterService(&chat_callback_service);
  // 注册传统服务（同步模式）
  //builder.RegisterService(&transfer_service);


  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  std::cout << "Async Reactor Server listening on " << server_address
            << std::endl;

  server->Wait();  // 阻塞主线程，等待服务器关闭
}

int main(int argc, char** argv) {
  RunServer();
  return 0;
}
