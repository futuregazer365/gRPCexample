#pragma once

#include <QtWidgets/QMainWindow>
#include "ui_QT_grpc_callbackserver.h"
#include <mutex>  
#include "controller.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <QThread>
#include <QMap>
#include <QObject>
#include <QAtomicInteger>
#include <functional>
#include <QVariant>
#include <QMutex>
QT_BEGIN_NAMESPACE
namespace Ui { class QT_grpc_callbackserverClass; };
QT_END_NAMESPACE

class GetSpinBox1Reactor
    : public QObject, public grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse> 
{
  Q_OBJECT

 public:
  GetSpinBox1Reactor(QObject* parent = nullptr);
  void OnDone() override;
  void OnCancel() override;
  void OnWriteDone(bool ok) override;
  void sendSpinBoxValue(int value);

 private:
  controller::GetSpinBox1Resopnse response;
  std::mutex writeMutex;     // 保护写入操作的线程安全
  bool hasNewValue = false;  // 是否有新值待发送
  bool isWriting = false;  // 是否正在写入
  int latestValue = 0;    // 最新的值

};


class GetDoubleSpinBox1Reactor
    : public QObject,public grpc::ServerWriteReactor<controller::GetDoubleSpinBox1Resopnse>
{
  Q_OBJECT

 public:
  explicit GetDoubleSpinBox1Reactor(QObject* parent = nullptr);
  void OnDone() override;
  void OnCancel() override;
  void OnWriteDone(bool ok) override;
  void sendDoubleSpinBoxValue(double value);

 private:
  controller::GetDoubleSpinBox1Resopnse response;
  std::mutex writeMutex;     // 保护写入操作的线程安全
  bool hasNewValue = false;  // 是否有新值待发送
  bool isWriting = false;    // 是否正在写入
  double latestValue = 0;       // 最新的值
};

class ControllerServiceImpl : public controller::Controller::CallbackService {
 public:
  grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse>* GetSpinBox1(
      grpc::CallbackServerContext* context,
      const controller::GetSpinBox1Request* request) override;
  grpc::ServerWriteReactor<controller::GetDoubleSpinBox1Resopnse>*GetDoubleSpinBox1(
      grpc::CallbackServerContext* context,
                    const controller::GetSpinBox1Request* request) override;
};

class MonitorWorker : public QObject {
  Q_OBJECT

 public:

  // 单例相关实现
  static QScopedPointer<MonitorWorker>
      m_instance;  // 使用QScopedPointer管理单例实例
  static QMutex m_mutex;  // 保护单例实例的线程安全
  MonitorWorker();
  ~MonitorWorker();

  // 禁止拷贝和赋值
  MonitorWorker(const MonitorWorker&) = delete;
  MonitorWorker& operator=(const MonitorWorker&) = delete;
  // 获取单例实例
  static MonitorWorker* getInstance();
  // 注册值获取函数
  void registerValueGetter(const QString& key,
                           std::function<QVariant()> getter);
 public slots:
  // 开始监视指定键的值变化
  void startAllMonitoring(int intervalMs = 100);
  void startMonitoring(const QString& key, int intervalMs = 100);
  void stopMonitoring(const QString& key);
  void stopAllMonitoring();
 signals:
  void valueChanged(const QString& key, QVariant oldValue, QVariant newValue);
  void errorOccurred(const QString& error);
  void finished();

 private slots:
  void checkValue();

 private:
  std::function<int64_t()> m_valueGetter;  // 获取值的函数
  QAtomicInteger<bool> m_monitoring;       // 是否正在监视


  int m_intervalMs;                        // 监视间隔时间（毫秒）
  bool m_checkScheduled = false;           // 标记是否已安排检查任务
  QMap<QString, std::function<QVariant()>>
      m_valueGetters;                                     // 多个值获取函数映射
  QMap<QString, QAtomicInteger<bool>> m_monitoringFlags;  // 多个监视标志映射
  QMap<QString, QVariant> m_lastValues;                   // 多个上次值映射
  QMutex m_mapMutex;                                      // 保护映射数据结构的互斥锁
};

class QT_grpc_callbackserver : public QMainWindow
{
    Q_OBJECT

public:
    QT_grpc_callbackserver(QWidget *parent = nullptr);
    ~QT_grpc_callbackserver();
    void SetuiTextEditAppend(const QString& text);
    Q_INVOKABLE qint64 getSpinBoxValue();
    Q_INVOKABLE double getDoubleSpinBoxValue();
   public slots:
    void on_shutdownButton_clicked();
    void on_pushButton2_clicked();
    void onValueChanged(const QString& key, QVariant oldValue,
                        QVariant newValue);
    void stopMonitoring();
   signals:
    void send_value_changed(int value);
    void send_double_value_changed(double value);
    void serverShutdownComplete();
    void shutdownRequested();
    

   private:
    Ui::QT_grpc_callbackserverClass* ui;
    void runServer();
    void runMonitor();
    std::unique_ptr<grpc::Server> server;
    QThread *serverThread;

    QThread* m_workerThread;
    //MonitorWorker* m_worker;
};




