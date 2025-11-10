#include "QT_grpc_callbackclient.h"

GetSpinBox1Reader::GetSpinBox1Reader(
    controller::Controller::Stub* stub,
    controller::GetSpinBox1Request& request) :request_(request)
{
    stub->async()->GetSpinBox1(&context_, &request_, this);
    StartRead(&response_);
    StartCall();
}

void GetSpinBox1Reader::OnReadDone(bool ok) 
{
    if (ok) {
      // 获取当前时间点
      auto now = std::chrono::system_clock::now();
      // 转换为毫秒时间戳
      auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                        now.time_since_epoch())
                        .count();
      auto s = millis;
      std::cout << "[ASYNC SPINVALUE RECEIVED] "
                << " Time : " << s << "millsecond"
                << ", VALUE : " << response_.spinbox_value()
                << std::endl;
      //Cancel();  // 只读取一条日志后取消订阅
      // 继续读取下一条日志
      StartRead(&response_);
    } else {
      std::cout << "[ASYNC SPINVALUE RECEIVED FAILD] "
                << std::endl;
    }
}

void GetSpinBox1Reader::OnDone(const grpc::Status& status) 
{
    std::unique_lock<std::mutex> l(mu_);
    status_ = status;
    done_ = true;
    cv_.notify_one();
}

GetDoubleSpinBox1Reader::GetDoubleSpinBox1Reader(
    controller::Controller::Stub* stub,
    controller::GetSpinBox1Request& request) 
{
  stub->async()->GetDoubleSpinBox1(&context_, &request_, this);
  StartRead(&response_);
  StartCall();
}

void GetDoubleSpinBox1Reader::OnReadDone(bool ok) 
{
  if (ok) {
    // 获取当前时间点
    auto now = std::chrono::system_clock::now();
    // 转换为毫秒时间戳
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                      now.time_since_epoch())
                      .count();
    auto s = millis;
    std::cout << "[ASYNC SPINVALUE RECEIVED] "
              << " Time : " << s << "millsecond"
              << ", VALUE : " << response_.doublespinbox_value() << std::endl;
    // Cancel();  // 只读取一条日志后取消订阅
    //  继续读取下一条日志
    StartRead(&response_);
  } else {
    std::cout << "[ASYNC SPINVALUE RECEIVED FAILD] " << std::endl;
  }
}

void GetDoubleSpinBox1Reader::OnDone(const grpc::Status& status) 
{
  std::unique_lock<std::mutex> l(mu_);
  status_ = status;
  done_ = true;
  cv_.notify_one();
}

grpc::Status GetDoubleSpinBox1Reader::Await() {
  std::unique_lock<std::mutex> l(mu_);
  cv_.wait(l, [this]() { return done_; });
  return std::move(status_);
}

bool GetDoubleSpinBox1Reader::IsDone() 
{
  std::unique_lock<std::mutex> l(mu_);
  return done_;
}

void GetDoubleSpinBox1Reader::Cancel() { context_.TryCancel(); }

grpc::Status GetSpinBox1Reader::Await() {
    std::unique_lock<std::mutex> l(mu_);
    cv_.wait(l, [this]() { return done_; });
    return std::move(status_);
}

bool GetSpinBox1Reader::IsDone() 
{
    std::unique_lock<std::mutex> l(mu_);
    return done_;
}

void GetSpinBox1Reader::Cancel() 
{
    context_.TryCancel();
}

ControllerClient::ControllerClient(std::shared_ptr<grpc::Channel> channel)
    : stub_(controller::Controller::NewStub(channel)) 
{
}

std::shared_ptr<GetSpinBox1Reader> ControllerClient::GetSpinBox1Async() 
{
    controller::GetSpinBox1Request request;
    auto reader = std::make_shared<GetSpinBox1Reader>(stub_.get(), request);
    return reader;
}

std::shared_ptr<GetDoubleSpinBox1Reader>
ControllerClient::GetDoubleSpinBox1Async() {
  controller::GetSpinBox1Request request;
  auto reader = std::make_shared<GetDoubleSpinBox1Reader>(stub_.get(), request);
  return reader;
}
