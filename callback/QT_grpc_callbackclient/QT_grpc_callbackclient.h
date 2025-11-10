#pragma once
#include <grpcpp/grpcpp.h>
#include "controller.grpc.pb.h"  // 同样引入
#include <condition_variable>
#include <mutex> // 用于 std::mutex
class GetSpinBox1Reader
    : public grpc::ClientReadReactor<controller::GetSpinBox1Resopnse> 
{
 public:
    GetSpinBox1Reader(controller::Controller::Stub* stub,
                      controller::GetSpinBox1Request& request);
    void OnReadDone(bool ok) override;
    void OnDone(const grpc::Status& status) override;
    grpc::Status Await();
    bool IsDone();
    void Cancel();

 private:
    controller::GetSpinBox1Request request_;
    grpc::ClientContext context_;
    controller::GetSpinBox1Resopnse response_;
    grpc::Status status_;
    bool done_ = false;
    std::condition_variable cv_;
    std::mutex mu_;

};

class GetDoubleSpinBox1Reader
    : public grpc::ClientReadReactor<controller::GetDoubleSpinBox1Resopnse> 
{
 public:
    GetDoubleSpinBox1Reader(controller::Controller::Stub* stub,
                      controller::GetSpinBox1Request& request);
    void OnReadDone(bool ok) override;
    void OnDone(const grpc::Status& status) override;
    grpc::Status Await();
    bool IsDone();
    void Cancel();
 private:
    controller::GetSpinBox1Request request_;
    grpc::ClientContext context_;
    controller::GetDoubleSpinBox1Resopnse response_;
    grpc::Status status_;
    bool done_ = false;
    std::condition_variable cv_;
    std::mutex mu_;
};

class ControllerClient {
public:
    ControllerClient(std::shared_ptr<grpc::Channel> channel);
    std::shared_ptr<GetSpinBox1Reader> GetSpinBox1Async();
    std::shared_ptr<GetDoubleSpinBox1Reader> GetDoubleSpinBox1Async();
 private:
    std::unique_ptr<controller::Controller::Stub> stub_;
};
